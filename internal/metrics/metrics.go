// Package metrics holds the fetcher's counters: per source, plus true wire
// bytes counted at the TCP connection, so TLS and gzip are included.
package metrics

import (
	"context"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Source struct {
	Jobs, Failed, NotModified, Retries atomic.Int64
	Records, Bytes, Chunks             atomic.Int64 // staged (uncompressed envelope bytes)
	BodyBytes                          atomic.Int64 // response body bytes read for this source
	Reconnects                         atomic.Int64 // streams only
	LastEventNs                        atomic.Int64 // upstream timestamp of the newest event (streams)
	LastStagedNs                       atomic.Int64 // wall clock of the newest committed chunk
}

type Registry struct {
	mu      sync.Mutex
	sources map[string]*Source

	NetRead, NetWritten atomic.Int64
}

func NewRegistry() *Registry { return &Registry{sources: map[string]*Source{}} }

func (r *Registry) Source(name string) *Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sources[name]
	if !ok {
		s = &Source{}
		r.sources[name] = s
	}
	return s
}

func (r *Registry) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.sources))
	for n := range r.sources {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// DialContext wraps d so every connection's reads and writes are counted.
func (r *Registry) DialContext(d *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := d.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &countingConn{Conn: c, r: r}, nil
	}
}

type countingConn struct {
	net.Conn
	r *Registry
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.r.NetRead.Add(int64(n))
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.r.NetWritten.Add(int64(n))
	return n, err
}

// Rates turns successive snapshots into per-second rates for the metrics log line.
type Rates struct {
	at      time.Time
	netRead int64
	body    map[string]int64
	records map[string]int64
}

type Report struct {
	NetReadBytes int64                     `json:"net_read_bytes"`
	NetMBps      float64                   `json:"net_mb_s"`
	Sources      map[string]map[string]any `json:"sources"`
}

func (rt *Rates) Report(r *Registry, now time.Time) Report {
	dt := now.Sub(rt.at).Seconds()
	if rt.at.IsZero() || dt < 1 {
		dt = 0 // too short an interval for meaningful rates
	}
	rep := Report{NetReadBytes: r.NetRead.Load(), Sources: map[string]map[string]any{}}
	if dt > 0 {
		rep.NetMBps = round2(float64(rep.NetReadBytes-rt.netRead) / dt / 1e6)
	}
	body, recs := map[string]int64{}, map[string]int64{}
	for _, name := range r.Names() {
		s := r.Source(name)
		b, n := s.BodyBytes.Load(), s.Records.Load()
		body[name], recs[name] = b, n
		m := map[string]any{
			"jobs": s.Jobs.Load(), "failed": s.Failed.Load(), "not_modified": s.NotModified.Load(),
			"retries": s.Retries.Load(), "records": n, "bytes": s.Bytes.Load(), "chunks": s.Chunks.Load(),
			"body_bytes": b, "reconnects": s.Reconnects.Load(),
		}
		if dt > 0 {
			m["records_per_s"] = round2(float64(n-rt.records[name]) / dt)
			m["body_mb_s"] = round2(float64(b-rt.body[name]) / dt / 1e6)
		}
		if ev := s.LastEventNs.Load(); ev > 0 {
			m["upstream_lag_s"] = round2(float64(now.UnixNano()-ev) / 1e9)
		}
		if st := s.LastStagedNs.Load(); st > 0 {
			m["since_staged_s"] = round2(float64(now.UnixNano()-st) / 1e9)
		}
		rep.Sources[name] = m
	}
	rt.at, rt.netRead, rt.body, rt.records = now, rep.NetReadBytes, body, recs
	return rep
}

func round2(f float64) float64 { return float64(int64(f*100+0.5)) / 100 }
