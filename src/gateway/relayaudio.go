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
	}, binaryOnly(func(p []byte) []byte {
		if !c.on.Load() {
			return p
		}
		c.in = c.in[:0]
		for i := 0; i+1 < len(p); i += 2 {
			c.in = append(c.in, int16(binary.LittleEndian.Uint16(p[i:])))
		}
		return c.enc.Encode(c.in, nil)
	}))
}

// toKioskBytes turns the intercom's bytes into what goes to the kiosk.
func (c *audioConv) toKioskBytes(b []byte) []byte {
	return c.toKiosk.convert(b, func(head []byte) ([]byte, bool) {
		if hasProtocol(head, relayAudioProtocol) {
			c.on.Store(true)
		}
		// The kiosk offered no subprotocol and takes none.
		return withoutHeader(head, protocolHeader), c.on.Load()
	}, binaryOnly(func(p []byte) []byte {
		c.out = c.dec.Decode(p, c.out[:0])
		out := make([]byte, 2*len(c.out))
		for i, v := range c.out {
			binary.LittleEndian.PutUint16(out[2*i:], uint16(v))
		}
		return out
	}))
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
