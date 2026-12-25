package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"time"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/stage"
)

// event is one message from a long-lived stream.
type event struct {
	cursor     string // resume position (Jetstream time_us, SSE Last-Event-ID)
	payload    []byte // single-line JSON
	recvNs     int64
	upstreamNs int64 // event time from upstream when known, for lag metrics
}

type streamConn interface {
	Next() (event, error)
	Close() error
}

type dialStream func(ctx context.Context, env *Env, cursor string) (streamConn, error)

var errPaused = errors.New("paused by disk guard")

// runStream drives a stream source. It reconnects with backoff, resumes from
// the last cursor, rotates chunks, and drops the connection while the disk
// guard is paused. Upstream replay (cursor / Last-Event-ID) makes a pause
// lossless, as long as it is shorter than the server's retention window.
func runStream(ctx context.Context, env *Env, cfg config.Source, dial dialStream) {
	m := env.Metrics.Source(cfg.Name)
	rot := &stage.Rotator{
		Dir: env.Stage, Src: cfg.Name,
		MaxAge: cfg.RotateEvery.Duration, MaxBytes: cfg.RotateBytes,
		OnCommit: func(c *stage.Chunk) {
			m.Chunks.Add(1)
			m.Records.Add(int64(c.Records))
			m.Bytes.Add(c.Bytes)
			m.LastStagedNs.Store(time.Now().UnixNano())
		},
	}
	defer func() {
		if err := rot.Flush(); err != nil {
			slog.Warn("final flush failed", "source", cfg.Name, "err", err)
		}
	}()
	if env.Once {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.OnceDuration.Duration)
		defer cancel()
	}

	cursor := env.Stage.ReadCursor(cfg.Name)
	if cursor != "" {
		slog.Info("resuming stream", "source", cfg.Name, "cursor", cursor)
	}
	delay := time.Second
	for ctx.Err() == nil {
		if env.Guard.Paused() {
			if err := rot.Flush(); err != nil {
				slog.Warn("flush before pause failed", "source", cfg.Name, "err", err)
			}
			slog.Info("stream paused by disk guard", "source", cfg.Name)
			if env.Guard.Wait(ctx) != nil {
				return
			}
		}
		started := time.Now()
		n, err := streamOnce(ctx, env, cfg, dial, rot, &cursor)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errPaused) {
			continue
		}
		if healthySession(time.Since(started), n) {
			delay = time.Second
		}
		m.Reconnects.Add(1)
		slog.Warn("stream disconnected", "source", cfg.Name, "err", err, "retry_in", delay.String())
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
		delay = min(delay*2, time.Minute)
	}
}

// healthySession reports whether a session earns a backoff reset: it lasted a
// minute, or it delivered events for a few seconds. During a cursor replay the
// server drops fast readers every ~40-70 s; those sessions made progress, and
// escalating to a 1 min backoff would stall the catch-up for no reason.
func healthySession(d time.Duration, events int) bool {
	return d > time.Minute || (events > 0 && d >= 5*time.Second)
}

func streamOnce(ctx context.Context, env *Env, cfg config.Source, dial dialStream, rot *stage.Rotator, cursor *string) (n int, err error) {
	m := env.Metrics.Source(cfg.Name)
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn, err := dial(sctx, env, *cursor)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	slog.Info("stream connected", "source", cfg.Name)

	events := make(chan event, 4096)
	errc := make(chan error, 1)
	go func() {
		for {
			ev, err := conn.Next()
			if err != nil {
				errc <- err
				return
			}
			m.BodyBytes.Add(int64(len(ev.payload)))
			select {
			case events <- ev:
			case <-sctx.Done():
				return
			}
		}
	}()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	idle := time.NewTimer(cfg.IdleTimeout.Duration)
	defer idle.Stop()
	for {
		select {
		case ev := <-events:
			idle.Reset(cfg.IdleTimeout.Duration)
			if err := rot.Write(ev.cursor, ev.recvNs, ev.payload); err != nil {
				return n, fmt.Errorf("staging: %w", err)
			}
			n++
			if ev.cursor != "" {
				*cursor = ev.cursor
			}
			if ev.upstreamNs > 0 {
				m.LastEventNs.Store(ev.upstreamNs)
			}
		case err := <-errc:
			return n, err
		case <-tick.C:
			if err := rot.Tick(); err != nil {
				return n, fmt.Errorf("staging: %w", err)
			}
			if env.Guard.Paused() {
				return n, errPaused
			}
		case <-idle.C:
			return n, fmt.Errorf("no data for %s", cfg.IdleTimeout.Duration)
		case <-ctx.Done():
			return n, ctx.Err()
		}
	}
}

// ---- helpers -------------------------------------------------------------------

func withParams(raw string, params map[string][]string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for k, vs := range params {
		q.Del(k)
		for _, v := range vs {
			q.Add(k, v)
		}
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// scanInt finds `key` (e.g. `"time_us":`) and parses the integer after it.
// It's a cheap byte scan, not a JSON parse: good enough for top-level numeric
// fields that appear before any nested object with the same name.
func scanInt(b []byte, key string) int64 {
	i := bytes.Index(b, []byte(key))
	if i < 0 {
		return 0
	}
	j := i + len(key)
	for j < len(b) && b[j] == ' ' {
		j++
	}
	k := j
	for k < len(b) && b[k] >= '0' && b[k] <= '9' {
		k++
	}
	n, _ := strconv.ParseInt(string(b[j:k]), 10, 64)
	return n
}

// singleLine compacts payloads that contain newlines, because envelopes are one per line.
func singleLine(p []byte) ([]byte, error) {
	if bytes.IndexByte(p, '\n') < 0 {
		return p, nil
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, p); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
