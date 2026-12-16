package gateway

import (
	"bytes"
	"encoding/binary"
)

// ---- WebSocket frames in a stream --------------------------------------------
//
// The gateway reads an audio or video socket's frames as they pass through the
// tunnel (relayaudio.go, relayvideo.go): the HTTP head first, then each whole
// frame; what is not whole yet waits for more.

// wsWay is one direction of the socket: its HTTP head first, then frames.
type wsWay struct {
	buf  []byte
	body bool // past the HTTP head
	raw  bool // nothing to read: pass the rest untouched
}

// wsMsg is one whole WebSocket frame.
type wsMsg struct {
	b0      byte   // FIN, RSV and the opcode
	key     []byte // the mask key, nil when unmasked
	payload []byte // unmasked, a copy
	raw     []byte // the frame as it came
}

func (f wsMsg) binary() bool { return f.b0&0x80 != 0 && f.b0&0x0F == 2 }

func (f wsMsg) text() bool { return f.b0&0x80 != 0 && f.b0&0x0F == 1 }

// binaryOnly turns a payload's coding into a frame's: a whole binary frame
// goes on coded, masked with its own key, or not at all when nothing is left
// of it; any other frame as it came.
func binaryOnly(code func([]byte) []byte) func(wsMsg) []byte {
	return func(f wsMsg) []byte {
		if !f.binary() {
			return f.raw
		}
		coded := code(f.payload)
		if len(coded) == 0 {
			return nil
		}
		return wsFrame(f.b0, f.key, coded)
	}
}

// convert passes the HTTP head through mark, which may add to it and says
// whether to read on, and then each whole frame through each, which returns
// what goes on in its place. An answer other than 101 ends the reading.
func (w *wsWay) convert(b []byte, mark func([]byte) ([]byte, bool), each func(wsMsg) []byte) []byte {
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
		head, reading := mark(head)
		out = append(head, "\r\n"...)
		w.body = true
		if !reading {
			w.raw = true
			out, w.buf = append(out, rest...), nil
			return out
		}
		w.buf = rest
	}
	for {
		n, f := nextFrame(w.buf)
		if n == 0 {
			break
		}
		out = append(out, each(f)...)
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
// it is not whole yet, and the frame.
func nextFrame(b []byte) (int, wsMsg) {
	if len(b) < 2 {
		return 0, wsMsg{}
	}
	masked := b[1]&0x80 != 0
	size, at := uint64(b[1]&0x7F), 2
	switch size {
	case 126:
		if len(b) < 4 {
			return 0, wsMsg{}
		}
		size, at = uint64(binary.BigEndian.Uint16(b[2:])), 4
	case 127:
		if len(b) < 10 {
			return 0, wsMsg{}
		}
		size, at = binary.BigEndian.Uint64(b[2:]), 10
	}
	var key []byte
	if masked {
		if len(b) < at+4 {
			return 0, wsMsg{}
		}
		key, at = append([]byte(nil), b[at:at+4]...), at+4
	}
	if uint64(len(b)-at) < size {
		return 0, wsMsg{}
	}
	n := at + int(size)
	payload := append([]byte(nil), b[at:n]...)
	if key != nil {
		for i := range payload {
			payload[i] ^= key[i&3]
		}
	}
	return n, wsMsg{b0: b[0], key: key, payload: payload, raw: append([]byte(nil), b[:n]...)}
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
