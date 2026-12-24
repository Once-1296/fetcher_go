package fetch

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/guard"
	"polyglot/fetcher/internal/metrics"
	"polyglot/fetcher/internal/source"
	"polyglot/fetcher/internal/stage"
)

type envelope struct {
	Src         string          `json:"src"`
	Key         string          `json:"key"`
	FetchedAtNs int64           `json:"fetched_at_ns"`
	Payload     json.RawMessage `json:"payload"`
}

func newTestPool(t *testing.T) (*Pool, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := stage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		StagingDir: dir, Workers: 2, DefaultRatePerSec: 1000, MaxRetries: 3,
		RequestTimeout: config.Duration{Duration: 5 * time.Second}, UserAgent: "test",
		Sources: []config.Source{{Name: "s"}},
	}
	reg := metrics.NewRegistry()
	return NewPool(cfg, NewTransport(cfg, reg), st, guard.New(dir, 0, 0), reg), dir
}

func readChunks(t *testing.T, dir string) []envelope {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "s", "*.jsonl*"))
	var out []envelope
	for _, f := range files {
		b, _ := os.ReadFile(f)
		if filepath.Ext(f) == ".gz" {
			zr, err := gzip.NewReader(bytes.NewReader(b))
			if err != nil {
				t.Fatal(err)
			}
			b, _ = io.ReadAll(zr)
		}
		for _, line := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
			var e envelope
			if err := json.Unmarshal(line, &e); err != nil {
				t.Fatalf("bad envelope %q: %v", line, err)
			}
			out = append(out, e)
		}
	}
	return out
}

func TestPollRetriesThenStagesThenHonours304(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch hits.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			if r.Header.Get("If-None-Match") == `"v1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"v1"`)
			w.Write([]byte("{\n  \"a\": [1, 2]\n}"))
		}
	}))
	defer srv.Close()

	p, dir := newTestPool(t)
	cond := &source.Conditional{}
	job := func() *source.Job {
		return &source.Job{Source: "s", Key: "k", URL: srv.URL, Decode: source.JSONDocument, Cond: cond}
	}
	if err := p.do(context.Background(), job()); err != nil {
		t.Fatal(err)
	}
	if err := p.do(context.Background(), job()); err != nil {
		t.Fatal(err)
	}
	envs := readChunks(t, dir)
	if len(envs) != 1 || string(envs[0].Payload) != `{"a":[1,2]}` || envs[0].Src != "s" {
		t.Fatalf("unexpected chunks: %+v", envs)
	}
	m := p.metrics.Source("s")
	if m.Retries.Load() != 1 || m.NotModified.Load() != 1 || m.BodyBytes.Load() == 0 {
		t.Fatalf("retries=%d not_modified=%d body=%d", m.Retries.Load(), m.NotModified.Load(), m.BodyBytes.Load())
	}
}

func TestArchiveLinesAndIdempotency(t *testing.T) {
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write([]byte("{\"id\":1}\n{\"id\":2}\r\n\n{\"id\":3}\n"))
	zw.Close()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write(gz.Bytes())
	}))
	defer srv.Close()

	p, dir := newTestPool(t)
	job := &source.Job{Source: "s", Key: "2024-01-01-0", URL: srv.URL, Decode: source.GzipJSONLines, Idempotent: true, Gzip: true}
	for range 2 {
		if err := p.do(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	}
	if envs := readChunks(t, dir); len(envs) != 3 || string(envs[2].Payload) != `{"id":3}` {
		t.Fatalf("unexpected chunks: %+v", envs)
	}
	if hits.Load() != 1 {
		t.Fatalf("idempotent job fetched %d times", hits.Load())
	}
	if gz, _ := filepath.Glob(filepath.Join(dir, "s", "*.jsonl.gz")); len(gz) != 1 {
		t.Fatalf("want one gzip chunk, got %v", gz)
	}
}

func TestDiskGuardBlocksJobs(t *testing.T) {
	p, dir := newTestPool(t)
	p.guard = guard.New(dir, 1e9, 0) // demand 1 EB free: always paused
	p.guard.Check()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := p.do(ctx, &source.Job{Source: "s", Key: "k", URL: "http://127.0.0.1:1", Decode: source.JSONDocument})
	if err != context.DeadlineExceeded {
		t.Fatalf("want deadline exceeded while paused, got %v", err)
	}
}

func TestPermanent4xxNotRetried(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	p, dir := newTestPool(t)
	err := p.do(context.Background(), &source.Job{Source: "s", Key: "k", URL: srv.URL, Decode: source.JSONDocument})
	if err == nil || hits.Load() != 1 {
		t.Fatalf("err=%v hits=%d", err, hits.Load())
	}
	if tmps, _ := filepath.Glob(filepath.Join(dir, "s", "*.tmp")); len(tmps) != 0 {
		t.Fatalf("left tmp files: %v", tmps)
	}
}
