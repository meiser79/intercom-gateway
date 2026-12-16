package tests

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// videoKiosk sends 40 video frames on a video socket, the first a key frame,
// and another key frame when asked; it counts the acks it gets.
func videoKiosk(t *testing.T) (string, int, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	var acks, keyAsks atomic.Int64
	up := websocket.Upgrader{}
	frame := func(key bool) []byte {
		b := make([]byte, 1000)
		if key {
			b[0] = 1
		}
		return b
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		out := make(chan []byte, 100)
		go func() {
			for {
				_, msg, err := c.ReadMessage()
				if err != nil {
					close(out)
					return
				}
				var m struct{ Type string }
				_ = json.Unmarshal(msg, &m)
				switch m.Type {
				case "ack":
					acks.Add(1)
				case "key":
					keyAsks.Add(1)
					out <- frame(true)
				}
			}
		}()
		for i := 0; i < 40; i++ {
			_ = c.WriteMessage(websocket.BinaryMessage, frame(i == 0))
		}
		for f := range out {
			_ = c.WriteMessage(websocket.BinaryMessage, f)
		}
	}))
	t.Cleanup(srv.Close)
	host, port, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	n, _ := strconv.Atoi(port)
	return host, n, &acks, &keyAsks
}

// The gateway acknowledges the kiosk's video frames itself and passes on as
// many as the intercom has acknowledged plus 15; after the drops the next it
// passes on is a key frame, which it asked the kiosk for.
func TestRelayPacesTheKiosksVideo(t *testing.T) {
	host, port, acks, keyAsks := videoKiosk(t)
	url, _ := relayGatewayRelay(t, host, port, 0, 0)
	c, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.WriteJSON(map[string]any{"type": "hello", "id": "intercom-1", "name": "Pixel", "version": "test",
		"token": makeToken(relayKey, "relay", "intercom-1")}); err != nil {
		t.Fatal(err)
	}
	p := &fakeIntercom{t: t, c: c}
	p.control()
	openEcho(t, p, host, port)
	p.send(tData, 1, "GET /api/intercom/video/call-1 HTTP/1.1\r\nHost: kiosk\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")

	data := make(chan string, 1000)
	go func() {
		for {
			_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
			kind, msg, err := c.ReadMessage()
			if err != nil {
				close(data)
				return
			}
			if kind == websocket.BinaryMessage && msg[0] == tData {
				data <- string(msg[5:])
			}
		}
	}()
	// frames reads what comes within a second: the frames, key or not.
	var in []byte
	head := false
	frames := func() []bool {
		var got []bool
		quiet := time.After(time.Second)
		for {
			select {
			case b, ok := <-data:
				if !ok {
					t.Fatal("tunnel closed")
				}
				in = append(in, b...)
			case <-quiet:
				return got
			}
			if !head {
				end := bytes.Index(in, []byte("\r\n\r\n"))
				if end < 0 {
					continue
				}
				head, in = true, in[end+4:]
			}
			for len(in) >= 4 && len(in) >= 4+int(binary.BigEndian.Uint16(in[2:])) {
				n := int(binary.BigEndian.Uint16(in[2:]))
				got = append(got, in[4]&1 == 1)
				in = in[4+n:]
			}
		}
	}
	first := frames()
	if len(first) != 15 || !first[0] {
		t.Fatalf("without an ack the intercom got %d frames (first a key frame: %v), want 15", len(first), len(first) > 0 && first[0])
	}
	if acks.Load() != 40 {
		t.Fatalf("the kiosk got %d acks for 40 frames", acks.Load())
	}
	// The intercom's ack, masked as a client's: a key frame comes next.
	ack := []byte(`{"type":"ack","n":15}`)
	frame := append([]byte{0x81, 0x80 | byte(len(ack)), 0, 0, 0, 0}, ack...)
	p.send(tData, 1, string(frame))
	next := frames()
	if len(next) == 0 || !next[0] || keyAsks.Load() != 1 {
		t.Fatalf("after the ack the intercom got %v, the kiosk was asked for %d key frames", next, keyAsks.Load())
	}
}
