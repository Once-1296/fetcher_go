package source

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"polyglot/fetcher/internal/config"
)

// GHArchive walks hourly dumps from https://www.gharchive.org/ and keeps
// several hours in flight at once, which is where the worker pool pays off
// during a backfill. With no End set, it keeps up with the live hour.
type GHArchive struct {
	cfg        config.Source
	start, end time.Time // end is the zero Time when following live
	latest     bool      // start = "latest": begin at the newest published hour
}

const ghLayout = "2006-01-02-15"

// Hour H is complete at H+1:00. Publishing lags, so wait this long before asking.
const ghPublishLag = 15 * time.Minute

func newGHArchive(c config.Source) (*GHArchive, error) {
	g := &GHArchive{cfg: c}
	var err error
	if c.Start == "latest" {
		g.latest = true
	} else if g.start, err = time.ParseInLocation(ghLayout, c.Start, time.UTC); err != nil {
		return nil, fmt.Errorf("source %q: bad start: %w", c.Name, err)
	}
	if c.End != "" {
		if g.end, err = time.ParseInLocation(ghLayout, c.End, time.UTC); err != nil {
			return nil, fmt.Errorf("source %q: bad end: %w", c.Name, err)
		}
	}
	if g.cfg.URL == "" {
		g.cfg.URL = "https://data.gharchive.org/{hour}.json.gz"
	}
	return g, nil
}

func (g *GHArchive) Name() string { return g.cfg.Name }

// key renders an hour in GH Archive's naming: the hour has no zero padding (2015-01-01-3).
func ghKey(t time.Time) string {
	return fmt.Sprintf("%04d-%02d-%02d-%d", t.Year(), t.Month(), t.Day(), t.Hour())
}

func (g *GHArchive) Run(ctx context.Context, env *Env) {
	start := g.start
	if g.latest {
		start = time.Now().UTC().Add(-time.Hour - ghPublishLag).Truncate(time.Hour)
	}
	for h := start; ; h = h.Add(time.Hour) {
		if !g.end.IsZero() && h.After(g.end) {
			return
		}
		if avail := h.Add(time.Hour + ghPublishLag); time.Now().Before(avail) {
			if env.Once {
				return
			}
			select {
			case <-time.After(time.Until(avail)):
			case <-ctx.Done():
				return
			}
		}
		key := ghKey(h)
		if env.IsDone(g.cfg.Name, key) {
			continue
		}
		j := &Job{
			Source:        g.cfg.Name,
			Key:           key,
			URL:           strings.ReplaceAll(g.cfg.URL, "{hour}", key),
			Headers:       g.cfg.Headers,
			Decode:        GzipJSONLines,
			Idempotent:    true,
			Gzip:          true,
			RetryNotFound: true,
			Finish: func(err error) {
				if err != nil {
					slog.Warn("archive hour failed", "source", g.cfg.Name, "key", key, "err", err)
				}
			},
		}
		// Unlike Poll, don't wait for completion. The send blocks only while
		// every worker is busy, so the pool sets the backfill concurrency.
		select {
		case env.Jobs <- j:
		case <-ctx.Done():
			return
		}
	}
}
