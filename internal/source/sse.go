package source

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"polyglot/fetcher/internal/config"
)

// SSE consumes a Server-Sent Events stream, such as Wikimedia EventStreams
// (https://stream.wikimedia.org/v2/stream/recentchange). It resumes with
// Last-Event-ID.
type SSE struct{ cfg config.Source }

func (s *SSE) Name() string                      { return s.cfg.Name }
func (s *SSE) Run(ctx context.Context, env *Env) { runStream(ctx, env, s.cfg, s.dial) }

const maxSSELine = 16 << 20

func (s *SSE) dial(ctx context.Context, env *Env, cursor string) (streamConn, error) {
	u, err := withParams(s.cfg.URL, s.cfg.Params)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("User-Agent", env.UserAgent) // Wikimedia rejects requests without a descriptive UA
	if cursor != "" {
		req.Header.Set("Last-Event-ID", cursor)
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := env.Stream.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		return nil, fmt.Errorf("sse: http %d: %s", resp.StatusCode, bytes.TrimSpace(body))
	}
	return &sseConn{body: resp.Body, br: bufio.NewReaderSize(resp.Body, 64<<10), lastID: cursor}, nil
}

type sseConn struct {
	body   io.ReadCloser
	br     *bufio.Reader
	lastID string // per the spec, the last event ID persists across events
}

func (c *sseConn) Close() error { return c.body.Close() }

// Next parses lines until a blank line dispatches an event that has data.
func (c *sseConn) Next() (event, error) {
	var data []byte
	have := false
	for {
		line, err := c.readLine()
		if err != nil {
			return event{}, err
		}
		if len(line) == 0 {
			if !have {
				continue
			}
			// Wikimedia publishes synthetic "canary" events for its own monitoring.
			if bytes.Contains(data, []byte(`"domain":"canary"`)) {
				data, have = nil, false
				continue
			}
			p, err := singleLine(data)
			if err != nil {
				return event{}, fmt.Errorf("sse: bad JSON data: %w", err)
			}
			return event{
				cursor:     c.lastID,
				payload:    p,
				recvNs:     time.Now().UnixNano(),
				upstreamNs: scanInt(p, `"timestamp":`) * int64(time.Second),
			}, nil
		}
		if line[0] == ':' { // comment / keep-alive
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) {
		case "data":
			if have {
				data = append(data, '\n')
			}
			data = append(data, value...)
			have = true
		case "id":
			c.lastID = string(value)
		}
	}
}

func (c *sseConn) readLine() ([]byte, error) {
	var line []byte
	for {
		chunk, err := c.br.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > maxSSELine {
			return nil, fmt.Errorf("sse: line exceeds %d bytes", maxSSELine)
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return nil, err
		}
		return bytes.TrimRight(line, "\r\n"), nil
	}
}
