// Package guard pauses fetching when disk space runs low. A pause is triggered
// when the filesystem's free space falls below a floor, or when the
// pipeline's own data directory grows past its budget.
//
// Downstream retention (the encoder deleting old segments) is what frees
// space again. The guard only applies backpressure.
package guard

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

const GiB = 1 << 30

type Disk struct {
	dataDir string
	minFree uint64 // bytes free on the filesystem
	maxUsed uint64 // bytes used under dataDir; 0 = unlimited

	mu     sync.Mutex
	ready  chan struct{} // closed while not paused
	paused bool
	reason string
	free   uint64
	total  uint64
	used   uint64
}

func New(dataDir string, minFreeGB, maxDataGB float64) *Disk {
	ready := make(chan struct{})
	close(ready)
	return &Disk{
		dataDir: dataDir,
		minFree: uint64(minFreeGB * GiB),
		maxUsed: uint64(maxDataGB * GiB),
		ready:   ready,
	}
}

// Run re-checks every interval until ctx ends. Check is also called once up front.
func (d *Disk) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			d.Check()
		case <-ctx.Done():
			return
		}
	}
}

func (d *Disk) Check() {
	var st syscall.Statfs_t
	if err := syscall.Statfs(d.dataDir, &st); err != nil {
		slog.Warn("statfs failed", "dir", d.dataDir, "err", err)
		return
	}
	free := st.Bavail * uint64(st.Bsize)
	total := st.Blocks * uint64(st.Bsize)
	used := DirUsage(d.dataDir)

	reason := ""
	switch {
	case free < d.minFree:
		reason = fmt.Sprintf("filesystem free %.1f GB < floor %.1f GB", gb(free), gb(d.minFree))
	case d.maxUsed > 0 && used > d.maxUsed:
		reason = fmt.Sprintf("data dir %.1f GB > budget %.1f GB", gb(used), gb(d.maxUsed))
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	d.free, d.total, d.used = free, total, used
	switch {
	case reason != "" && !d.paused:
		d.paused, d.reason = true, reason
		d.ready = make(chan struct{})
		slog.Warn("disk guard: pausing fetch", "reason", reason)
	case reason == "" && d.paused:
		d.paused, d.reason = false, ""
		close(d.ready)
		slog.Info("disk guard: resuming fetch", "free_gb", gb(free), "data_gb", gb(used))
	case reason != "":
		d.reason = reason
	}
}

// Wait blocks while paused.
func (d *Disk) Wait(ctx context.Context) error {
	d.mu.Lock()
	ch := d.ready
	d.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *Disk) Paused() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.paused
}

type Stats struct {
	FreeGB    float64 `json:"free_gb"`
	TotalGB   float64 `json:"total_gb"`
	DataGB    float64 `json:"data_gb"`
	BudgetGB  float64 `json:"budget_gb"`
	MinFreeGB float64 `json:"min_free_gb"`
	Paused    bool    `json:"paused"`
	Reason    string  `json:"reason,omitempty"`
}

func (d *Disk) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return Stats{
		FreeGB: r2(gb(d.free)), TotalGB: r2(gb(d.total)), DataGB: r2(gb(d.used)),
		BudgetGB: r2(gb(d.maxUsed)), MinFreeGB: r2(gb(d.minFree)), Paused: d.paused, Reason: d.reason,
	}
}

// DirUsage sums allocated blocks (not apparent size) under root.
func DirUsage(root string) uint64 {
	var total uint64
	filepath.WalkDir(root, func(_ string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return nil
		}
		if info, err := e.Info(); err == nil {
			if st, ok := info.Sys().(*syscall.Stat_t); ok {
				total += uint64(st.Blocks) * 512
			} else {
				total += uint64(info.Size())
			}
		}
		return nil
	})
	return total
}

func gb(b uint64) float64  { return float64(b) / GiB }
func r2(f float64) float64 { return float64(int64(f*100+0.5)) / 100 }
