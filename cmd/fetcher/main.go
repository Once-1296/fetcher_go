// Command fetcher pulls web APIs and streams concurrently and stages raw JSON
// for the C++ encoder. Logs go to stderr as JSON lines, which the Python
// supervisor parses. Lines with "metrics": true carry per-source counters,
// wire throughput, and disk-guard state.
//
//	fetcher -config data/run/fetcher.json [-once] [-v]
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"polyglot/fetcher/internal/config"
	"polyglot/fetcher/internal/fetch"
	"polyglot/fetcher/internal/guard"
	"polyglot/fetcher/internal/metrics"
	"polyglot/fetcher/internal/source"
	"polyglot/fetcher/internal/stage"
)

func main() {
	cfgPath := flag.String("config", "fetcher.json", "path to fetcher JSON config")
	once := flag.Bool("once", false, "one round per source, then exit (streams run for once_duration)")
	verbose := flag.Bool("v", false, "debug logging")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	if err := run(*cfgPath, *once); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(cfgPath string, once bool) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	st, err := stage.Open(cfg.StagingDir)
	if err != nil {
		return err
	}
	if n, err := st.CleanTmp(); err != nil {
		return err
	} else if n > 0 {
		slog.Info("removed stale tmp chunks", "count", n)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	reg := metrics.NewRegistry()
	disk := guard.New(cfg.DataDir, cfg.MinFreeGB, cfg.MaxDataGB)
	disk.Check()
	go disk.Run(ctx, cfg.DiskCheckInterval.Duration)
	if s := disk.Stats(); s.Paused {
		slog.Warn("starting paused", "reason", s.Reason)
	}

	tr := fetch.NewTransport(cfg, reg)
	pool := fetch.NewPool(cfg, tr, st, disk, reg)
	jobs := make(chan *source.Job) // unbuffered: backpressure goes straight to sources
	env := &source.Env{
		Jobs:      jobs,
		IsDone:    st.Done,
		Once:      once,
		Stage:     st,
		Guard:     disk,
		Metrics:   reg,
		Stream:    &http.Client{Transport: tr}, // no Timeout: it would kill long-lived streams
		Dial:      reg.DialContext(&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}),
		UserAgent: cfg.UserAgent,
	}

	var srcWG sync.WaitGroup
	for _, sc := range cfg.Sources {
		src, err := source.New(sc)
		if err != nil {
			return err
		}
		reg.Source(sc.Name) // register up front so idle sources still report
		srcWG.Go(func() { src.Run(ctx, env) })
	}
	go func() { srcWG.Wait(); close(jobs) }()

	rates := &metrics.Rates{}
	rates.Report(reg, time.Now()) // baseline for the first interval
	stopMetrics := reportMetrics(reg, rates, disk, cfg.MetricsInterval.Duration)
	start := time.Now()
	slog.Info("fetcher started", "sources", len(cfg.Sources), "workers", cfg.Workers,
		"staging", cfg.StagingDir, "once", once, "disk", disk.Stats())
	pool.Run(ctx, jobs)
	srcWG.Wait() // stream sources don't use the pool. Wait for their final flush.
	stopMetrics()
	logMetrics(reg, rates, disk, "fetcher stopped", "elapsed_s", time.Since(start).Seconds())
	return nil
}

func reportMetrics(reg *metrics.Registry, rates *metrics.Rates, disk *guard.Disk, every time.Duration) (stop func()) {
	t := time.NewTicker(every)
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-t.C:
				logMetrics(reg, rates, disk, "metrics")
			case <-done:
				return
			}
		}
	}()
	return func() { t.Stop(); close(done) }
}

func logMetrics(reg *metrics.Registry, rates *metrics.Rates, disk *guard.Disk, msg string, extra ...any) {
	rep := rates.Report(reg, time.Now())
	args := append([]any{
		"metrics", true,
		"net_read_bytes", rep.NetReadBytes,
		"net_mb_s", rep.NetMBps,
		"disk", disk.Stats(),
		"sources", rep.Sources,
	}, extra...)
	slog.Info(msg, args...)
}
