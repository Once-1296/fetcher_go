// Package fetch runs Jobs on a bounded worker pool. It applies per-source rate
// limits, the disk guard, exponential backoff with jitter, Retry-After, and
// conditional GETs, and streams each response into a staging chunk.
package fetch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/guard"
	"polyglot/fetcher/internal/metrics"
	"polyglot/fetcher/internal/source"
	"polyglot/fetcher/internal/stage"
)

// ErrNotModified is a successful no-op: the server returned 304.
var ErrNotModified = errors.New("not modified")

type httpError struct {
	status     int
	retryAfter time.Duration
	retryable  bool
}

func (e *httpError) Error() string { return fmt.Sprintf("http %d", e.status) }

type Pool struct {
	cfg     *config.Config
	client  *http.Client
	stage   *stage.Dir
	guard   *guard.Disk
	metrics *metrics.Registry
	limits  map[string]*limiter
}

// NewTransport builds the shared HTTP transport. Every connection is counted
// in reg's wire-byte totals.
func NewTransport(cfg *config.Config, reg *metrics.Registry) *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           reg.DialContext(&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   cfg.Workers,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
}

func NewPool(cfg *config.Config, tr http.RoundTripper, st *stage.Dir, g *guard.Disk, reg *metrics.Registry) *Pool {
	p := &Pool{
		cfg:     cfg,
		client:  &http.Client{Transport: tr, Timeout: cfg.RequestTimeout.Duration},
		stage:   st,
		guard:   g,
		metrics: reg,
		limits:  map[string]*limiter{},
	}
	for _, s := range cfg.Sources {
		r := s.RatePerSec
		if r <= 0 {
			r = cfg.DefaultRatePerSec
		}
		p.limits[s.Name] = newLimiter(r)
	}
	return p
}

// Run consumes jobs until the channel is closed, then waits for in-flight work.
func (p *Pool) Run(ctx context.Context, jobs <-chan *source.Job) {
	var wg sync.WaitGroup
	for range p.cfg.Workers {
		wg.Go(func() {
			for j := range jobs {
				err := p.do(ctx, j)
				if j.Finish != nil {
					j.Finish(err)
				}
			}
		})
	}
	wg.Wait()
	for _, l := range p.limits {
		l.stop()
	}
}

func (p *Pool) do(ctx context.Context, j *source.Job) error {
	if j.Idempotent && p.stage.Done(j.Source, j.Key) {
		return nil
	}
	m := p.metrics.Source(j.Source)
	m.Jobs.Add(1)
	var err error
	for attempt := 0; ; attempt++ {
		if err = p.guard.Wait(ctx); err != nil {
			return err
		}
		if err = p.limits[j.Source].wait(ctx); err != nil {
			return err
		}
		err = p.once(ctx, j, m)
		if err == nil || errors.Is(err, ErrNotModified) {
			if err != nil {
				m.NotModified.Add(1)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var he *httpError
		retryable := !errors.As(err, &he) || he.retryable // network errors: retry
		if !retryable || attempt >= p.cfg.MaxRetries {
			break
		}
		delay := backoff(attempt)
		if he != nil && he.retryAfter > delay {
			delay = he.retryAfter
		}
		m.Retries.Add(1)
		slog.Debug("retrying", "source", j.Source, "key", j.Key, "attempt", attempt+1, "in", delay, "err", err)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	m.Failed.Add(1)
	return err
}

func (p *Pool) once(ctx context.Context, j *source.Job, m *metrics.Source) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, j.URL, nil)
	if err != nil {
		return &httpError{retryable: false}
	}
	req.Header.Set("User-Agent", p.cfg.UserAgent)
	for k, v := range j.Headers {
		req.Header.Set(k, v)
	}
	if j.Cond != nil {
		if etag, lm := j.Cond.Get(); etag != "" {
			req.Header.Set("If-None-Match", etag)
		} else if lm != "" {
			req.Header.Set("If-Modified-Since", lm)
		}
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16)) // allow conn reuse
		resp.Body.Close()
	}()
	fetchedNs := time.Now().UnixNano()

	switch s := resp.StatusCode; {
	case s == http.StatusNotModified:
		return ErrNotModified
	case s == http.StatusTooManyRequests || s >= 500:
		return &httpError{status: s, retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")), retryable: true}
	case s == http.StatusNotFound && j.RetryNotFound:
		return &httpError{status: s, retryAfter: time.Minute, retryable: true}
	case s >= 300:
		return &httpError{status: s}
	}

	chunk, err := p.stage.Begin(j.Source, j.Key, fetchedNs, stage.Options{MarkDone: j.Idempotent, Gzip: j.Gzip})
	if err != nil {
		return fmt.Errorf("staging: %w", err)
	}
	body := &countingReader{r: resp.Body, n: &m.BodyBytes}
	if err := j.Decode(body, chunk.WriteEnvelope); err != nil {
		chunk.Abort()
		return err
	}
	if err := chunk.Commit(); err != nil {
		return err
	}
	if j.Cond != nil {
		j.Cond.Set(resp.Header.Get("ETag"), resp.Header.Get("Last-Modified"))
	}
	m.Records.Add(int64(chunk.Records))
	m.Bytes.Add(chunk.Bytes)
	m.Chunks.Add(1)
	m.LastStagedNs.Store(time.Now().UnixNano())
	slog.Debug("staged", "source", j.Source, "key", j.Key, "records", chunk.Records, "bytes", chunk.Bytes)
	return nil
}

type countingReader struct {
	r io.Reader
	n interface{ Add(int64) int64 }
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// backoff is full-jitter exponential: rand[0, min(cap, base*2^attempt)).
func backoff(attempt int) time.Duration {
	const base, ceil = 500 * time.Millisecond, 60 * time.Second
	d := base << min(attempt, 10)
	if d > ceil {
		d = ceil
	}
	return time.Duration(rand.Int64N(int64(d))) + 50*time.Millisecond
}

func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		return time.Until(t)
	}
	return 0
}

// limiter is a one-token bucket: at most one request per 1/rate seconds per source.
type limiter struct{ t *time.Ticker }

func newLimiter(perSec float64) *limiter {
	return &limiter{t: time.NewTicker(time.Duration(float64(time.Second) / perSec))}
}

func (l *limiter) wait(ctx context.Context) error {
	select {
	case <-l.t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *limiter) stop() { l.t.Stop() }
