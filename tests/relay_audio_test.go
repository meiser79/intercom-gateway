package tests

import (
	"bytes"
	"encoding/binary"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// audioKiosk answers audio sockets: it reports the size of the first binary
// message and answers with one 80 ms PCM frame.
func audioKiosk(t *testing.T) (string, int, chan int) {
	t.Helper()
	got := make(chan int, 1)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		kind, msg, err := c.ReadMessage()
		if err != nil || kind != websocket.BinaryMessage {
			return
		}
		got <- len(msg)
		_ = c.WriteMessage(websocket.BinaryMessage, make([]byte, 2560))
		_, _, _ = c.ReadMessage()
	}))
	t.Cleanup(srv.Close)
	host, port, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	n, _ := strconv.Atoi(port)
	return host, n, got
}

// maskedFrame is a client's binary WebSocket frame of size bytes.
func maskedFrame(size int) string {
	b := []byte{0x82, 0x80 | 126, 0, 0, 1, 2, 3, 4}
	binary.BigEndian.PutUint16(b[2:], uint16(size))
	return string(append(b, make([]byte, size)...))
}

// audioThroughRelay opens an audio socket to the kiosk through the tunnel,
// offering G.722 or not, and returns the kiosk's answer head, the size of
// what the kiosk got for 640 bytes sent and the size of the frame that came
// back for the kiosk's 2560 bytes.
func audioThroughRelay(t *testing.T, offer bool) (string, int, int) {
	host, port, kioskGot := audioKiosk(t)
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
	req := "GET /api/intercom/audio/call-1 HTTP/1.1\r\nHost: kiosk\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
	if offer {
		req += "Sec-WebSocket-Protocol: intercom-g722\r\n"
	}
	p.send(tData, 1, req+"\r\n")

	var in []byte
	head := ""
	for head == "" {
		_, id, b := p.frame()
		if id == 1 {
			in = append(in, b...)
		}
		if end := bytes.Index(in, []byte("\r\n\r\n")); end >= 0 {
			head, in = string(in[:end+4]), in[end+4:]
		}
	}
	p.send(tData, 1, maskedFrame(640))
	var sent int
	select {
	case sent = <-kioskGot:
	case <-time.After(5 * time.Second):
		t.Fatal("the kiosk got no audio")
	}
	// The kiosk's frame: two bytes of header, two of length, the payload.
	for len(in) < 4 || len(in) < 4+int(binary.BigEndian.Uint16(in[2:])) {
		_, id, b := p.frame()
		if id == 1 {
			in = append(in, b...)
		}
	}
	return head, sent, int(binary.BigEndian.Uint16(in[2:]))
}

// Offered G.722, the gateway says it codes and carries the voice at a quarter
// of its size in the tunnel, as PCM to the kiosk.
func TestRelayAudioAsG722(t *testing.T) {
	head, sent, back := audioThroughRelay(t, true)
	if !strings.HasPrefix(head, "HTTP/1.1 101") || !strings.Contains(head, "Sec-WebSocket-Protocol: intercom-g722\r\n") {
		t.Fatalf("answer %q", head)
	}
	if sent != 2560 || back != 640 {
		t.Fatalf("the kiosk got %d bytes for 640, the intercom %d for 2560", sent, back)
	}
}

// Without the offer the audio passes as it is.
func TestRelayAudioStaysPCMWithoutTheOffer(t *testing.T) {
	head, sent, back := audioThroughRelay(t, false)
	if strings.Contains(head, "Sec-WebSocket-Protocol") {
		t.Fatalf("answer %q", head)
	}
	if sent != 640 || back != 2560 {
		t.Fatalf("the kiosk got %d bytes for 640, the intercom %d for 2560", sent, back)
	}
}

// kioskCallsThroughRelay has a kiosk open an audio socket to the intercom's
// port; the intercom answers taking G.722 or not. It returns the request the
// intercom got, the size of the frame the kiosk got for 640 bytes and the
// size of the payload the intercom got for the kiosk's 2560 bytes.
func kioskCallsThroughRelay(t *testing.T, take bool) (string, int, int) {
	host, port := echoKiosk(t)
	p, welcome := dialIntercom(t, relayGateway(t, host, port), relayKey)
	intercomPort, _ := welcome["port"].(float64)
	kiosk, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(intercomPort))))
	if err != nil {
		t.Fatal(err)
	}
	defer kiosk.Close()
	if _, err := kiosk.Write([]byte("GET /api/intercom/audio/call-1 HTTP/1.1\r\nHost: phone\r\nUpgrade: websocket\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	kind, id, _ := p.frame()
	if kind != tOpen {
		t.Fatalf("want an open, got frame %d", kind)
	}
	p.send(tOpened, id, "")
	req := ""
	for !strings.HasSuffix(req, "\r\n\r\n") {
		_, sid, b := p.frame()
		if sid == id {
			req += b
		}
	}
	answer := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
	if take {
		answer += "Sec-WebSocket-Protocol: intercom-g722\r\n"
	}
	server := append([]byte{0x82, 126, 0x02, 0x80}, make([]byte, 640)...) // 640 bytes, unmasked
	p.send(tData, id, answer+"\r\n"+string(server))

	// The kiosk reads the answer and the frame after it.
	_ = kiosk.SetReadDeadline(time.Now().Add(5 * time.Second))
	var in []byte
	buf := make([]byte, 8192)
	end := -1
	for end < 0 || len(in) < end+4 || len(in) < end+4+4+int(binary.BigEndian.Uint16(in[end+4+2:])) {
		n, err := kiosk.Read(buf)
		if err != nil {
			t.Fatalf("the kiosk read %q: %v", in, err)
		}
		in = append(in, buf[:n]...)
		end = bytes.Index(in, []byte("\r\n\r\n"))
	}
	if strings.Contains(string(in[:end]), "Sec-WebSocket-Protocol") {
		t.Fatalf("the kiosk got a subprotocol it did not offer: %q", in[:end])
	}
	frame := in[end+4:]
	got := int(binary.BigEndian.Uint16(frame[2:]))

	if _, err := kiosk.Write([]byte(maskedFrame(2560))); err != nil {
		t.Fatal(err)
	}
	var out []byte
	for len(out) < 4 || len(out) < 8+int(binary.BigEndian.Uint16(out[2:])) {
		_, sid, b := p.frame()
		if sid == id {
			out = append(out, b...)
		}
	}
	return req, got, int(binary.BigEndian.Uint16(out[2:]))
}

// A kiosk's call gets the gateway's offer; the intercom that takes it gets the
// voice as G.722, and the kiosk PCM.
func TestRelayKioskCallAsG722(t *testing.T) {
	req, toKiosk, toIntercom := kioskCallsThroughRelay(t, true)
	if !strings.Contains(req, "Sec-WebSocket-Protocol: intercom-g722\r\n") {
		t.Fatalf("request %q", req)
	}
	if toKiosk != 2560 || toIntercom != 640 {
		t.Fatalf("the kiosk got %d bytes for 640, the intercom %d for 2560", toKiosk, toIntercom)
	}
}

// An intercom that does not take the offer gets the audio as it is.
func TestRelayKioskCallStaysPCM(t *testing.T) {
	_, toKiosk, toIntercom := kioskCallsThroughRelay(t, false)
	if toKiosk != 640 || toIntercom != 2560 {
		t.Fatalf("the kiosk got %d bytes for 640, the intercom %d for 2560", toKiosk, toIntercom)
	}
}
