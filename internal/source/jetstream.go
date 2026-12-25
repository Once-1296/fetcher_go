package source

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"time"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/ws"
)

// Jetstream consumes Bluesky's JSON firehose over WebSocket
// (wss://jetstream2.us-east.bsky.network/subscribe). It resumes with
// ?cursor=<time_us>, rewound a few seconds as the Jetstream docs advise. The
// overlap re-delivers a few events, and the encoder dedupes them by payload hash.
// max_replay caps how far back a stale cursor may resume.
type Jetstream struct{ cfg config.Source }

func (j *Jetstream) Name() string                      { return j.cfg.Name }
func (j *Jetstream) Run(ctx context.Context, env *Env) { runStream(ctx, env, j.cfg, j.dial) }

const jetstreamRewind = 5 * time.Second

// clampCursor limits a time_us cursor to at most maxReplay before now (0 = no limit).
func clampCursor(us int64, now time.Time, maxReplay time.Duration) int64 {
	if maxReplay <= 0 {
		return us
	}
	return max(us, now.Add(-maxReplay).UnixMicro())
}

func (j *Jetstream) dial(ctx context.Context, env *Env, cursor string) (streamConn, error) {
	params := maps.Clone(j.cfg.Params)
	if params == nil {
		params = map[string][]string{}
	}
	if us, err := strconv.ParseInt(cursor, 10, 64); err == nil && us > 0 {
		us -= jetstreamRewind.Microseconds()
		if c := clampCursor(us, time.Now(), j.cfg.MaxReplay.Duration); c != us {
			slog.Warn("replay capped", "source", j.cfg.Name, "max_replay", j.cfg.MaxReplay.Duration.String(),
				"skipped", (time.Duration(c-us) * time.Microsecond).String())
			us = c
		}
		params["cursor"] = []string{strconv.FormatInt(us, 10)}
	}
	u, err := withParams(j.cfg.URL, params)
	if err != nil {
		return nil, err
	}
	h := http.Header{"User-Agent": {env.UserAgent}}
	for k, v := range j.cfg.Headers {
		h.Set(k, v)
	}
	c, _, err := ws.Dial(ctx, u, h, env.Dial)
	if err != nil {
		return nil, err
	}
	return &jetstreamConn{c: c, idle: j.cfg.IdleTimeout.Duration}, nil
}

type jetstreamConn struct {
	c    *ws.Conn
	idle time.Duration
}

func (c *jetstreamConn) Close() error { return c.c.Close() }

func (c *jetstreamConn) Next() (event, error) {
	for {
		c.c.SetReadDeadline(time.Now().Add(2 * c.idle))
		op, data, err := c.c.ReadMessage()
		if err != nil {
			return event{}, err
		}
		if op != ws.OpText {
			continue // zstd-compressed binary frames only appear with ?compress=true, which isn't requested
		}
		p, err := singleLine(data)
		if err != nil {
			return event{}, fmt.Errorf("jetstream: bad JSON: %w", err)
		}
		us := scanInt(p, `"time_us":`)
		ev := event{payload: p, recvNs: time.Now().UnixNano(), upstreamNs: us * 1000}
		if us > 0 {
			ev.cursor = strconv.FormatInt(us, 10)
		}
		return ev, nil
	}
}
