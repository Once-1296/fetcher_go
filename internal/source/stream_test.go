package source

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/guard"
	"polyglot/fetcher/internal/metrics"
	"polyglot/fetcher/internal/stage"
)

func testEnv(t *testing.T) (*Env, string) {
	dir := t.TempDir()
	st, err := stage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return &Env{
		Once: true, Stage: st, Guard: guard.New(dir, 0, 0), Metrics: metrics.NewRegistry(),
		Stream: http.DefaultClient, UserAgent: "test",
	}, dir
}

func TestSSEStreamParsesRotatesAndResumes(t *testing.T) {
	var lastIDs []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastIDs = append(lastIDs, r.Header.Get("Last-Event-ID"))
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		fmt.Fprint(w, ": keep-alive comment\n\n")
		fmt.Fprint(w, "event: message\nid: [{\"offset\":1}]\ndata: {\"timestamp\":1700000000,\"a\":1}\n\n")
		fmt.Fprint(w, "id: [{\"offset\":2}]\ndata: {\"meta\":{\"domain\":\"canary\"}}\n\n") // dropped
		fmt.Fprint(w, "id: [{\"offset\":3}]\ndata: {\"b\":\ndata:  2}\n\n")                 // multi-line data
		fl.Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()

	env, dir := testEnv(t)
	cfg := config.Source{
		Name: "wm", Kind: "sse", URL: srv.URL,
		RotateEvery: config.Duration{Duration: time.Hour}, RotateBytes: 1 << 20,
		IdleTimeout: config.Duration{Duration: time.Minute}, OnceDuration: config.Duration{Duration: 300 * time.Millisecond},
	}
	(&SSE{cfg: cfg}).Run(context.Background(), env)

	files, _ := filepath.Glob(filepath.Join(dir, "wm", "*.jsonl"))
	if len(files) != 1 {
		t.Fatalf("want 1 chunk flushed on exit, got %v", files)
	}
	b, _ := os.ReadFile(files[0])
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 events (canary dropped), got %d: %s", len(lines), b)
	}
	var env2 struct {
		Key     string          `json:"key"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &env2); err != nil {
		t.Fatal(err)
	}
	if env2.Key != `[{"offset":3}]` || string(env2.Payload) != `{"b":2}` {
		t.Fatalf("got key=%s payload=%s", env2.Key, env2.Payload)
	}
	if c := env.Stage.ReadCursor("wm"); c != `[{"offset":3}]` {
		t.Fatalf("cursor %q", c)
	}
	m := env.Metrics.Source("wm")
	if m.LastEventNs.Load() != 1700000000*int64(time.Second) || m.Records.Load() != 2 {
		t.Fatalf("metrics: last_event=%d records=%d", m.LastEventNs.Load(), m.Records.Load())
	}

	// A second run resumes from the persisted cursor.
	(&SSE{cfg: cfg}).Run(context.Background(), env)
	if len(lastIDs) != 2 || lastIDs[0] != "" || lastIDs[1] != `[{"offset":3}]` {
		t.Fatalf("Last-Event-ID sequence %q", lastIDs)
	}
}

func TestScanInt(t *testing.T) {
	if got := scanInt([]byte(`{"did":"x","time_us": 1725911162329308,"kind":"commit"}`), `"time_us":`); got != 1725911162329308 {
		t.Fatal(got)
	}
	if scanInt([]byte(`{}`), `"time_us":`) != 0 {
		t.Fatal("missing key should be 0")
	}
}

func TestHealthySessionResetsBackoffOnProgress(t *testing.T) {
	for _, c := range []struct {
		d      time.Duration
		events int
		want   bool
	}{
		{2 * time.Minute, 0, true},      // long session, even if idle
		{45 * time.Second, 90000, true}, // replay session dropped by the server
		{2 * time.Second, 10, false},    // connect-then-drop: keep backing off
		{30 * time.Second, 0, false},    // connected but nothing arrived
	} {
		if got := healthySession(c.d, c.events); got != c.want {
			t.Errorf("healthySession(%s, %d) = %v, want %v", c.d, c.events, got, c.want)
		}
	}
}

func TestClampCursorCapsReplay(t *testing.T) {
	now := time.UnixMicro(10_000_000_000_000)
	old := now.Add(-12 * time.Hour).UnixMicro()
	recent := now.Add(-10 * time.Minute).UnixMicro()
	if got, want := clampCursor(old, now, time.Hour), now.Add(-time.Hour).UnixMicro(); got != want {
		t.Errorf("old cursor: got %d, want %d", got, want)
	}
	if got := clampCursor(recent, now, time.Hour); got != recent {
		t.Errorf("recent cursor changed: %d → %d", recent, got)
	}
	if got := clampCursor(old, now, 0); got != old {
		t.Errorf("max_replay 0 must not clamp")
	}
}
