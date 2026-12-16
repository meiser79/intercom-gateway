package tests

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A video socket's data waits while the tunnel has much on its way, so the
// voice goes first; an ack lets it on.
func TestRelayVideoWaitsForAcks(t *testing.T) {
	host, port := echoKiosk(t)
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
	p := &fakeIntercom{t: t, c: c, acks: false}
	p.control()
	openEcho(t, p, host, port)
	want := "GET /api/intercom/video/call-1 HTTP/1.1\r\n\r\n" + strings.Repeat("v", 100000)
	p.send(tData, 1, want)

	// Without an ack, the echo stops after the backlog and one more read.
	data := make(chan int, 1000)
	go func() {
		for {
			_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
			kind, msg, err := c.ReadMessage()
			if err != nil {
				close(data)
				return
			}
			if kind == websocket.BinaryMessage && msg[0] == tData {
				data <- len(msg) - 5
			}
		}
	}()
	got := 0
	quiet := time.After(time.Second)
wait:
	for {
		select {
		case n := <-data:
			got += n
		case <-quiet:
			break wait
		}
	}
	if got == 0 || got > 24<<10+32<<10 {
		t.Fatalf("got %d bytes of %d without an ack", got, len(want))
	}
	// Acks let the rest on.
	for got < len(want) {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(got))
		p.send(tAck, 1, string(n[:]))
		select {
		case n, ok := <-data:
			if !ok {
				t.Fatal("tunnel closed")
			}
			got += n
		case <-time.After(5 * time.Second):
			t.Fatalf("stuck at %d bytes of %d", got, len(want))
		}
	}
	if got != len(want) {
		t.Fatalf("got %d bytes, want %d", got, len(want))
	}
}
