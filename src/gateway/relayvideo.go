package gateway

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"sync"
	"sync/atomic"
)

// ---- the kiosk's video through the tunnel ------------------------------------
//
// Each side of a video socket lets six frames go unacknowledged, 400 ms at 15
// frames per second; through the tunnel an acknowledgement often takes longer,
// so the kiosk dropped frames whatever the link carried. The gateway therefore
// acknowledges the kiosk's frames itself, at once on the home network, and
// passes them on only while at most relayVideoInFlight frames to the intercom
// are unacknowledged and the tunnel has at most relayBacklog on its way. Any
// other frame it drops, then waits for a key frame, so the decoder never sees
// a gap, and asks the kiosk for one as soon as there is room again. It keeps
// the intercom's acknowledgements, which count the frames it passed on.
// Everything else, the intercom's frames and the kiosk's acknowledgements of
// them included, passes as it is.

const (
	relayVideoPath     = "GET /api/intercom/video/"
	relayVideoInFlight = 15
	videoKeyFlag       = 1 // the first byte of a frame's header, set on a key frame
)

// videoPacer paces one video socket's frames from the kiosk; fromKiosk runs on
// the stream's reading goroutine, toKiosk on its writing one.
type videoPacer struct {
	fromKiosk, toKiosk wsWay
	backlog            func() int64            // what the tunnel has on its way
	write              func(frame []byte) bool // to the kiosk, between whole frames

	kioskClient atomic.Bool // the kiosk opened the socket: what goes to it is unmasked
	received    int         // frames from the kiosk, acknowledged to it
	waitingKey  atomic.Bool
	askedKey    atomic.Bool
	sent        atomic.Int64 // frames passed on to the intercom
	acked       atomic.Int64 // the intercom's acknowledgements of them
	dropped     atomic.Int64
	mu          sync.Mutex // the kiosk's frames counted, for the log
}

// fromKioskBytes turns the kiosk's bytes into what goes into the tunnel.
func (v *videoPacer) fromKioskBytes(b []byte) []byte {
	return v.fromKiosk.convert(b, func(head []byte) ([]byte, bool) {
		v.kioskClient.Store(!bytes.HasPrefix(head, []byte("HTTP/")))
		return head, true
	}, func(f wsMsg) []byte {
		if !f.binary() {
			return f.raw
		}
		v.mu.Lock()
		v.received++
		n := v.received
		v.mu.Unlock()
		v.tell(map[string]any{"type": "ack", "n": n})
		key := len(f.payload) > 0 && f.payload[0]&videoKeyFlag != 0
		full := !v.room()
		if !full && (!v.waitingKey.Load() || key) {
			v.waitingKey.Store(false)
			v.askedKey.Store(false)
			v.sent.Add(1)
			return f.raw
		}
		v.waitingKey.Store(true)
		v.dropped.Add(1)
		if !full {
			v.askKey()
		}
		return nil
	})
}

// toKioskBytes keeps the intercom's acknowledgements and passes the rest.
func (v *videoPacer) toKioskBytes(b []byte) []byte {
	return v.toKiosk.convert(b, func(head []byte) ([]byte, bool) {
		return head, true
	}, func(f wsMsg) []byte {
		if !f.text() {
			return f.raw
		}
		var m struct {
			Type string `json:"type"`
			N    int64  `json:"n"`
		}
		if json.Unmarshal(f.payload, &m) != nil || m.Type != "ack" {
			return f.raw
		}
		if m.N > v.acked.Load() && m.N <= v.sent.Load() {
			v.acked.Store(m.N)
		}
		// Room again after drops: the key frame is asked for at once.
		if v.waitingKey.Load() && v.room() {
			v.askKey()
		}
		return nil
	})
}

// room is whether a frame may go on to the intercom now.
func (v *videoPacer) room() bool {
	return v.sent.Load()-v.acked.Load() < relayVideoInFlight && v.backlog() <= relayBacklog
}

// askKey asks the kiosk for a key frame, once until one went on.
func (v *videoPacer) askKey() {
	if v.askedKey.CompareAndSwap(false, true) {
		v.tell(map[string]any{"type": "key"})
	}
}

// tell sends the kiosk a text message, masked when the gateway is the client
// side of the socket to it.
func (v *videoPacer) tell(m map[string]any) {
	payload, _ := json.Marshal(m)
	var key []byte
	if !v.kioskClient.Load() {
		key = make([]byte, 4)
		_, _ = rand.Read(key)
	}
	v.write(wsFrame(0x81, key, payload))
}

// counts is what the kiosk sent, what went on and what was dropped.
func (v *videoPacer) counts() (int, int64, int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.received, v.sent.Load(), v.dropped.Load()
}
