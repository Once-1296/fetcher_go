package ws

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// serverFrame encodes an unmasked server→client frame.
func serverFrame(fin bool, op int, payload []byte) []byte {
	b0 := byte(op)
	if fin {
		b0 |= 0x80
	}
	out := []byte{b0}
	switch n := len(payload); {
	case n <= 125:
		out = append(out, byte(n))
	case n <= 0xffff:
		out = append(out, 126)
		out = binary.BigEndian.AppendUint16(out, uint16(n))
	default:
		out = append(out, 127)
		out = binary.BigEndian.AppendUint64(out, uint64(n))
	}
	return append(out, payload...)
}

// readClientFrame decodes a masked client→server frame.
func readClientFrame(t *testing.T, r *bufio.Reader) (int, []byte) {
	t.Helper()
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		t.Fatalf("read client frame: %v", err)
	}
	if h[1]&0x80 == 0 {
		t.Fatal("client frame not masked")
	}
	n := int(h[1] & 0x7f)
	var mask [4]byte
	io.ReadFull(r, mask[:])
	p := make([]byte, n)
	io.ReadFull(r, p)
	for i := range p {
		p[i] ^= mask[i&3]
	}
	return int(h[0] & 0x0f), p
}

func TestHandshakeFragmentsPingClose(t *testing.T) {
	big := strings.Repeat("x", 70_000) // exercises the 64-bit length form
	pongs := make(chan []byte, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Sec-WebSocket-Version") != "13" || r.URL.Query().Get("cursor") != "42" {
			http.Error(w, "bad request", 400)
			return
		}
		conn, brw, _ := w.(http.Hijacker).Hijack()
		defer conn.Close()
		brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
			"Sec-WebSocket-Accept: " + acceptKey(r.Header.Get("Sec-WebSocket-Key")) + "\r\n\r\n")
		brw.Write(serverFrame(true, OpText, []byte(`{"a":1}`)))
		brw.Write(serverFrame(false, OpText, []byte(`{"b":`)))
		brw.Write(serverFrame(true, OpPing, []byte("hi"))) // control frame between fragments
		brw.Write(serverFrame(true, OpContinuation, []byte(`2}`)))
		brw.Write(serverFrame(true, OpBinary, []byte(big)))
		brw.Write(serverFrame(true, OpClose, []byte{0x03, 0xe9, 'b', 'y', 'e'}))
		brw.Flush()
		op, p := readClientFrame(t, brw.Reader)
		if op == OpPong {
			pongs <- p
		}
		readClientFrame(t, brw.Reader) // close echo
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/subscribe?cursor=42", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`{"a":1}`, `{"b":2}`, big}
	for _, w := range want {
		_, data, err := c.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != w {
			t.Fatalf("got %d bytes %.20q, want %.20q", len(data), data, w)
		}
	}
	_, _, err = c.ReadMessage()
	var ce *CloseError
	if !errors.As(err, &ce) || ce.Code != 1001 || ce.Reason != "bye" {
		t.Fatalf("want close 1001, got %v", err)
	}
	if p := <-pongs; string(p) != "hi" {
		t.Fatalf("pong payload %q", p)
	}
}

func TestRejectsBadAccept(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	go func() {
		c, _ := ln.Accept()
		defer c.Close()
		http.ReadRequest(bufio.NewReader(c))
		io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: nope\r\n\r\n")
	}()
	_, _, err := Dial(context.Background(), "ws://"+ln.Addr().String()+"/", nil, nil)
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("want ErrProtocol, got %v", err)
	}
}

func TestRejectsMaskedServerFrame(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, brw, _ := w.(http.Hijacker).Hijack()
		defer conn.Close()
		brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
			"Sec-WebSocket-Accept: " + acceptKey(r.Header.Get("Sec-WebSocket-Key")) + "\r\n\r\n")
		brw.Write([]byte{0x81, 0x81, 1, 2, 3, 4, 'x' ^ 1})
		brw.Flush()
		time.Sleep(100 * time.Millisecond)
	}))
	defer srv.Close()
	c, _, err := Dial(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.ReadMessage(); !errors.Is(err, ErrProtocol) {
		t.Fatalf("want ErrProtocol, got %v", err)
	}
}
