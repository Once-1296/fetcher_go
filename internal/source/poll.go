package source

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"polyglot/fetcher/internal/config"
)

// Poll fetches one URL on a fixed interval, for example USGS GeoJSON feeds or
// OpenSky /states/all. Polls never overlap: the next tick waits for the
// previous fetch to finish.
type Poll struct {
	cfg  config.Source
	cond *Conditional
}

func (p *Poll) Name() string { return p.cfg.Name }

func (p *Poll) Run(ctx context.Context, env *Env) {
	t := time.NewTicker(p.cfg.Interval.Duration)
	defer t.Stop()
	for {
		j := &Job{
			Source:  p.cfg.Name,
			Key:     strconv.FormatInt(time.Now().Unix(), 10),
			URL:     p.cfg.URL,
			Headers: p.cfg.Headers,
			Decode:  JSONDocument,
			Cond:    p.cond,
		}
		err, ok := submit(ctx, env.Jobs, j)
		if !ok || env.Once {
			return
		}
		if err != nil {
			slog.Warn("poll failed", "source", p.cfg.Name, "err", err)
		}
		select {
		case <-t.C:
		case <-ctx.Done():
			return
		}
	}
}
