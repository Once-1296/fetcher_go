// Package ws is a minimal RFC 6455 WebSocket client: enough for a
// read-mostly firehose such as Bluesky Jetstream.
//
// Supported: ws:// and wss://, the opening handshake, text/binary messages,
// fragmentation, ping→pong, and the close handshake. It does no extensions
// (permessage-deflate) and no subprotocols. Client frames are masked as the
// RFC requires. Server frames must not be.
package ws

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	OpContinuation = 0x0
	OpText         = 0x1
	OpBinary       = 0x2
	OpClose        = 0x8
	OpPing         = 0x9
	OpPong         = 0xA
)

const acceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// DefaultMaxMessage caps one reassembled message, so a hostile or broken
// server can't make us allocate without bound.
const DefaultMaxMessage = 16 << 20

var ErrProtocol = errors.New("websocket protocol error")

// CloseError is returned by ReadMessage after the peer sends a close frame.
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string { return fmt.Sprintf("websocket closed: %d %s", e.Code, e.Reason) }

type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

type Conn struct {
	c          net.Conn
	br         *bufio.Reader
	wmu        sync.Mutex
	MaxMessage int
	closeOnce  sync.Once
}

// Dial opens a WebSocket connection. dial may be nil to use a plain net.Dialer.
func Dial(ctx context.Context, rawURL string, header http.Header, dial DialFunc) (*Conn, *http.Response, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, err
	}
	var secure bool
	switch u.Scheme {
	case "ws":
	case "wss":
		secure = true
	default:
		return nil, nil, fmt.Errorf("ws: unsupported scheme %q", u.Scheme)
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = map[bool]string{true: "443", false: "80"}[secure]
	}
	if dial == nil {
		dial = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
	}
	nc, err := dial(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, nil, err
	}
	// Bound the handshake by ctx: a deadline if it has one, else 15s.
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(15 * time.Second)
	}
	nc.SetDeadline(deadline)

	if secure {
		// Pin ALPN to http/1.1, because the Upgrade dance doesn't exist in HTTP/2.
		tc := tls.Client(nc, &tls.Config{ServerName: host, NextProtos: []string{"http/1.1"}})
		if err := tc.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, nil, err
		}
		nc = tc
	}

	var keyBytes [16]byte
	rand.Read(keyBytes[:])
	key := base64.StdEncoding.EncodeToString(keyBytes[:])

	httpURL := *u
	httpURL.Scheme = map[bool]string{true: "https", false: "http"}[secure]
	req := &http.Request{
		Method: http.MethodGet, URL: &httpURL, Host: u.Host,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{},
	}
	for k, vs := range header {
		req.Header[k] = vs
	}
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Key", key)
	req.Header.Set("Sec-WebSocket-Version", "13")
	if err := req.Write(nc); err != nil {
		nc.Close()
		return nil, nil, err
	}

	br := bufio.NewReaderSize(nc, 64<<10)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		nc.Close()
		return nil, resp, fmt.Errorf("ws: handshake status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") ||
		!headerHasToken(resp.Header, "Connection", "upgrade") ||
		resp.Header.Get("Sec-WebSocket-Accept") != acceptKey(key) {
		nc.Close()
		return nil, resp, fmt.Errorf("%w: bad handshake response headers", ErrProtocol)
	}
	nc.SetDeadline(time.Time{})
	// br may already hold the first frames. Keep reading through it.
	return &Conn{c: nc, br: br, MaxMessage: DefaultMaxMessage}, resp, nil
}

func acceptKey(key string) string {
	h := sha1.Sum([]byte(key + acceptGUID))
	return base64.StdEncoding.EncodeToString(h[:])
}

func headerHasToken(h http.Header, name, token string) bool {
	for _, v := range h.Values(name) {
		for _, t := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(t), token) {
				return true
			}
		}
	}
	return false
}

func (c *Conn) SetReadDeadline(t time.Time) error { return c.c.SetReadDeadline(t) }

// ReadMessage returns the next complete text or binary message. It answers
// pings itself. After the peer sends a close frame, it returns a *CloseError.
func (c *Conn) ReadMessage() (op int, data []byte, err error) {
	var msgOp int = -1
	var msg []byte
	for {
		fin, fop, payload, err := c.readFrame()
		if err != nil {
			return 0, nil, err
		}
		switch fop {
		case OpPing:
			if err := c.writeFrame(OpPong, payload); err != nil {
				return 0, nil, err
			}
			continue
		case OpPong:
			continue
		case OpClose:
			ce := &CloseError{Code: 1005}
			if len(payload) >= 2 {
				ce.Code = int(binary.BigEndian.Uint16(payload))
				ce.Reason = string(payload[2:])
			}
			c.writeFrame(OpClose, payload[:min(len(payload), 2)]) // echo the code
			c.c.Close()
			return 0, nil, ce
		case OpText, OpBinary:
			if msgOp != -1 {
				return 0, nil, fmt.Errorf("%w: new data frame inside fragmented message", ErrProtocol)
			}
			if fin {
				return fop, payload, nil
			}
			msgOp, msg = fop, payload
		case OpContinuation:
			if msgOp == -1 {
				return 0, nil, fmt.Errorf("%w: continuation without start", ErrProtocol)
			}
			if len(msg)+len(payload) > c.MaxMessage {
				return 0, nil, fmt.Errorf("%w: message exceeds %d bytes", ErrProtocol, c.MaxMessage)
			}
			msg = append(msg, payload...)
			if fin {
				return msgOp, msg, nil
			}
		default:
			return 0, nil, fmt.Errorf("%w: unknown opcode %#x", ErrProtocol, fop)
		}
	}
}

func (c *Conn) readFrame() (fin bool, op int, payload []byte, err error) {
	var h [2]byte
	if _, err = io.ReadFull(c.br, h[:]); err != nil {
		return
	}
	fin = h[0]&0x80 != 0
	if h[0]&0x70 != 0 {
		return false, 0, nil, fmt.Errorf("%w: reserved bits set (no extensions negotiated)", ErrProtocol)
	}
	op = int(h[0] & 0x0f)
	if h[1]&0x80 != 0 {
		return false, 0, nil, fmt.Errorf("%w: server frame is masked", ErrProtocol)
	}
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		n = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		n = binary.BigEndian.Uint64(ext[:])
	}
	if op >= 0x8 && (n > 125 || !fin) {
		return false, 0, nil, fmt.Errorf("%w: invalid control frame", ErrProtocol)
	}
	if n > uint64(c.MaxMessage) {
		return false, 0, nil, fmt.Errorf("%w: frame of %d bytes exceeds limit", ErrProtocol, n)
	}
	payload = make([]byte, n)
	_, err = io.ReadFull(c.br, payload)
	return
}

// writeFrame sends one masked, unfragmented frame. It is safe for concurrent use.
func (c *Conn) writeFrame(op int, payload []byte) error {
	buf := make([]byte, 0, 14+len(payload))
	buf = append(buf, 0x80|byte(op))
	switch n := len(payload); {
	case n <= 125:
		buf = append(buf, 0x80|byte(n))
	case n <= 0xffff:
		buf = append(buf, 0x80|126)
		buf = binary.BigEndian.AppendUint16(buf, uint16(n))
	default:
		buf = append(buf, 0x80|127)
		buf = binary.BigEndian.AppendUint64(buf, uint64(n))
	}
	var mask [4]byte
	rand.Read(mask[:])
	buf = append(buf, mask[:]...)
	for i, b := range payload {
		buf = append(buf, b^mask[i&3])
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := c.c.Write(buf)
	return err
}

// WriteMessage sends a text or binary message.
func (c *Conn) WriteMessage(op int, data []byte) error { return c.writeFrame(op, data) }

// Close sends a 1000 close frame as a best effort, then closes the socket.
// Safe to call from any goroutine. It unblocks a pending ReadMessage.
func (c *Conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.writeFrame(OpClose, []byte{0x03, 0xe8})
		err = c.c.Close()
	})
	return err
}
