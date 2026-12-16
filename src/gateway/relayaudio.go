package gateway

import (
	"bytes"
	"encoding/binary"
	"strings"
	"sync/atomic"

	"intercom-gateway/src/audio"
)

// ---- the voice in the tunnel as G.722 ---------------------------------------
//
// A call's audio socket carries 16 kHz PCM16, 256 kbit/s each way: over a slow
// mobile network that is most of what there is, and video gets little. The
// gateway can turn it into G.722 at 64 kbit/s toward the intercom and back
// into PCM toward the kiosk, which sees no difference. It reads the socket's
// WebSocket frames in the stream and codes the binary ones; text, control and
// fragmented frames pass as they are.
//
// The WebSocket subprotocol relayAudioProtocol agrees on it in the HTTP heads,
// as WebSocket libraries offer and take subprotocols themselves. When the
// intercom calls, its request offers it and the gateway names it in the
// kiosk's answer to say it codes. When the kiosk calls, the gateway offers it
// in the kiosk's request and codes only if the intercom's answer takes it. The
// kiosk never sees it. An intercom without G.722 neither offers nor takes it,
// and a socket with TLS cannot be read: both stay PCM.

const (
	relayAudioProtocol = "intercom-g722"
	relayAudioPath     = "GET /api/intercom/audio/"
	protocolHeader     = "Sec-WebSocket-Protocol"
)

// audioConv codes one audio socket; each way is used by one goroutine only.
type audioConv struct {
	fromKiosk wsWay       // PCM from the kiosk, G.722 to the intercom
	toKiosk   wsWay       // G.722 from the intercom, PCM to the kiosk
	on        atomic.Bool // the intercom's head took G.722
	enc       *audio.G722Encoder
	dec       *audio.G722Decoder
	in, out   []int16 // the samples of each way
}

func newAudioConv() *audioConv {
	return &audioConv{enc: audio.NewG722Encoder(), dec: audio.NewG722Decoder()}
}

// wsWay is one direction of the socket: its HTTP head first, then frames.
type wsWay struct {
	buf  []byte
	body bool // past the HTTP head
	raw  bool // nothing to code: pass the rest untouched
}

// fromKioskBytes turns the kiosk's bytes into what goes into the tunnel.
func (c *audioConv) fromKioskBytes(b []byte) []byte {
	return c.fromKiosk.convert(b, func(head []byte) ([]byte, bool) {
		// The kiosk's request offers G.722, and the intercom's answer decides
		// later; the kiosk's answer says the gateway codes.
		request := !bytes.HasPrefix(head, []byte("HTTP/"))
		if request || c.on.Load() {
			head = append(withoutHeader(head, protocolHeader), protocolHeader+": "+relayAudioProtocol+"\r\n"...)
		}
		return head, request || c.on.Load()
	}, func(p []byte) []byte {
		if !c.on.Load() {
			return p
		}
		c.in = c.in[:0]
		for i := 0; i+1 < len(p); i += 2 {
			c.in = append(c.in, int16(binary.LittleEndian.Uint16(p[i:])))
		}
		return c.enc.Encode(c.in, nil)
	})
}

// toKioskBytes turns the intercom's bytes into what goes to the kiosk.
func (c *audioConv) toKioskBytes(b []byte) []byte {
	return c.toKiosk.convert(b, func(head []byte) ([]byte, bool) {
		if hasProtocol(head, relayAudioProtocol) {
			c.on.Store(true)
		}
		// The kiosk offered no subprotocol and takes none.
		return withoutHeader(head, protocolHeader), c.on.Load()
	}, func(p []byte) []byte {
		c.out = c.dec.Decode(p, c.out[:0])
		out := make([]byte, 2*len(c.out))
		for i, v := range c.out {
			binary.LittleEndian.PutUint16(out[2*i:], uint16(v))
		}
		return out
	})
}

// hasProtocol reports whether the HTTP head names the WebSocket subprotocol.
func hasProtocol(head []byte, protocol string) bool {
	for _, l := range strings.Split(string(head), "\r\n")[1:] {
		name, value, ok := strings.Cut(l, ":")
		if !ok || !strings.EqualFold(strings.TrimSpace(name), protocolHeader) {
			continue
		}
		for _, p := range strings.Split(value, ",") {
			if strings.TrimSpace(p) == protocol {
				return true
			}
		}
	}
	return false
}

// withoutHeader is the HTTP head without the header's lines, its name in any
// case.
func withoutHeader(head []byte, name string) []byte {
	lines := strings.Split(string(head), "\r\n")
	out := lines[:1]
	for _, l := range lines[1:] {
		if n, _, ok := strings.Cut(l, ":"); ok && strings.EqualFold(strings.TrimSpace(n), name) {
			continue
		}
		out = append(out, l)
	}
	return []byte(strings.Join(out, "\r\n"))
}

// convert passes the HTTP head through mark, which may add to it and says
// whether to code, and then codes each whole binary frame's payload; what is
// not whole yet waits for more. An answer other than 101 ends the coding.
func (w *wsWay) convert(b []byte, mark func([]byte) ([]byte, bool), code func([]byte) []byte) []byte {
	if w.raw {
		return b
	}
	w.buf = append(w.buf, b...)
	var out []byte
	if !w.body {
		end := bytes.Index(w.buf, []byte("\r\n\r\n"))
		if end < 0 {
			if len(w.buf) > 16<<10 { // no HTTP: pass it on untouched
				w.raw = true
				out, w.buf = w.buf, nil
			}
			return out
		}
		head := append([]byte(nil), w.buf[:end+2]...)
		rest := w.buf[end+4:]
		if bytes.HasPrefix(head, []byte("HTTP/")) && !bytes.HasPrefix(head[bytes.IndexByte(head, ' ')+1:], []byte("101")) {
			w.raw = true
			out, w.buf = w.buf, nil
			return out
		}
		head, coding := mark(head)
		out = append(head, "\r\n"...)
		w.body = true
		if !coding {
			w.raw = true
			out, w.buf = append(out, rest...), nil
			return out
		}
		w.buf = rest
	}
	for {
		n, frame := nextFrame(w.buf, code)
		if n == 0 {
			break
		}
		out = append(out, frame...)
		w.buf = w.buf[n:]
	}
	if len(w.buf) == 0 {
		w.buf = nil
	} else {
		w.buf = append([]byte(nil), w.buf...)
	}
	return out
}

// nextFrame reads one WebSocket frame from b: how many bytes it took, 0 when
// it is not whole yet, and the frame to send on, coded when it is a whole
// binary one. A masked frame stays masked with its key.
func nextFrame(b []byte, code func([]byte) []byte) (int, []byte) {
	if len(b) < 2 {
		return 0, nil
	}
	fin, op := b[0]&0x80 != 0, b[0]&0x0F
	masked := b[1]&0x80 != 0
	size, at := uint64(b[1]&0x7F), 2
	switch size {
	case 126:
		if len(b) < 4 {
			return 0, nil
		}
		size, at = uint64(binary.BigEndian.Uint16(b[2:])), 4
	case 127:
		if len(b) < 10 {
			return 0, nil
		}
		size, at = binary.BigEndian.Uint64(b[2:]), 10
	}
	var key []byte
	if masked {
		if len(b) < at+4 {
			return 0, nil
		}
		key, at = b[at:at+4], at+4
	}
	if uint64(len(b)-at) < size {
		return 0, nil
	}
	n := at + int(size)
	if !fin || op != 2 {
		return n, b[:n]
	}
	payload := append([]byte(nil), b[at:n]...)
	if masked {
		for i := range payload {
			payload[i] ^= key[i&3]
		}
	}
	coded := code(payload)
	if len(coded) == 0 {
		return n, nil
	}
	return n, wsFrame(b[0], key, coded)
}

// wsFrame builds a frame with first byte b0, masked with key when one is given.
func wsFrame(b0 byte, key, payload []byte) []byte {
	out := []byte{b0, 0}
	m := byte(0)
	if key != nil {
		m = 0x80
	}
	switch n := len(payload); {
	case n < 126:
		out[1] = m | byte(n)
	case n < 1<<16:
		out[1] = m | 126
		out = binary.BigEndian.AppendUint16(out, uint16(n))
	default:
		out[1] = m | 127
		out = binary.BigEndian.AppendUint64(out, uint64(n))
	}
	if key != nil {
		out = append(out, key...)
		start := len(out)
		out = append(out, payload...)
		for i := range out[start:] {
			out[start+i] ^= key[i&3]
		}
		return out
	}
	return append(out, payload...)
}
