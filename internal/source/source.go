// Package source turns configured data sources into a stream of fetch Jobs.
//
// A Source owns its scheduling: when to fetch, which key to use, and how the
// response body becomes payload lines. The fetch pool owns the HTTP work:
// rate limits, retries, and conditional requests.
package source

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/guard"
	"polyglot/fetcher/internal/metrics"
	"polyglot/fetcher/internal/stage"
)

// Decoder converts a response body into one or more single-line JSON payloads.
type Decoder func(body io.Reader, emit func(payload []byte) error) error

// Conditional carries ETag / Last-Modified across successive polls of one URL.
type Conditional struct {
	mu            sync.Mutex
	etag, lastMod string
}

func (c *Conditional) Get() (etag, lastMod string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.etag, c.lastMod
}

func (c *Conditional) Set(etag, lastMod string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.etag, c.lastMod = etag, lastMod
}

type Job struct {
	Source  string
	Key     string // becomes part of the chunk filename; see contracts/FORMAT.md
	URL     string
	Headers map[string]string
	Decode  Decoder

	// Idempotent jobs are skipped if already committed, and leave a .done marker.
	Idempotent bool
	// Gzip stages the chunk as .jsonl.gz (bulk archive sources).
	Gzip bool
	// RetryNotFound treats 404 as "not published yet" instead of permanent.
	RetryNotFound bool
	// Cond enables If-None-Match / If-Modified-Since. Nil disables it.
	Cond *Conditional

	// Finish is called exactly once by the pool when the job is resolved.
	Finish func(err error)
}

// Env is everything a source may use. Request/response sources (poll,
// gharchive) submit Jobs to the pool. Stream sources (sse, jetstream) hold one
// long-lived connection and write chunks themselves through a stage.Rotator.
type Env struct {
	Jobs   chan<- *Job
	IsDone func(src, key string) bool
	Once   bool

	Stage     *stage.Dir
	Guard     *guard.Disk
	Metrics   *metrics.Registry
	Stream    *http.Client // no overall timeout: streams stay open indefinitely
	Dial      func(ctx context.Context, network, addr string) (net.Conn, error)
	UserAgent string
}

type Source interface {
	Name() string
	// Run produces data until ctx is cancelled or, with env.Once, until one
	// round (or OnceDuration, for streams) is complete.
	Run(ctx context.Context, env *Env)
}

func New(c config.Source) (Source, error) {
	switch c.Kind {
	case "poll":
		return &Poll{cfg: c, cond: &Conditional{}}, nil
	case "gharchive":
		return newGHArchive(c)
	case "sse":
		return &SSE{cfg: c}, nil
	case "jetstream":
		return &Jetstream{cfg: c}, nil
	}
	return nil, fmt.Errorf("unknown source kind %q", c.Kind)
}

// submit sends j and blocks until the pool resolves it. It returns false if ctx ended first.
func submit(ctx context.Context, jobs chan<- *Job, j *Job) (error, bool) {
	done := make(chan error, 1)
	j.Finish = func(err error) { done <- err }
	select {
	case jobs <- j:
	case <-ctx.Done():
		return nil, false
	}
	select {
	case err := <-done:
		return err, true
	case <-ctx.Done():
		return nil, false
	}
}

// ---- decoders ---------------------------------------------------------------

const maxDocBytes = 512 << 20

// JSONDocument emits the whole body as one compacted payload. This fits REST
// endpoints that return a single document (GeoJSON, OpenSky /states/all, ...).
func JSONDocument(body io.Reader, emit func([]byte) error) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxDocBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxDocBytes {
		return fmt.Errorf("document exceeds %d bytes", maxDocBytes)
	}
	var buf bytes.Buffer
	buf.Grow(len(raw))
	if err := json.Compact(&buf, raw); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return emit(buf.Bytes())
}

// GzipJSONLines emits one payload per line of a JSON-lines body, like GH
// Archive hours. A gzip'd body is decompressed, but if the transport already
// decoded it, the body is read as is. Lines pass through without validation:
// the C++ parser validates them.
func GzipJSONLines(body io.Reader, emit func([]byte) error) error {
	br := bufio.NewReaderSize(body, 1<<16)
	var r io.Reader = br
	if magic, _ := br.Peek(2); len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		zr, err := gzip.NewReader(br)
		if err != nil {
			return err
		}
		defer zr.Close()
		r = zr
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		line := bytes.TrimRight(sc.Bytes(), "\r")
		if len(line) == 0 {
			continue
		}
		if err := emit(line); err != nil {
			return err
		}
	}
	return sc.Err()
}
