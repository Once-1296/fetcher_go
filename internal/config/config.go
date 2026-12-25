// Package config loads the fetcher's JSON config. The Python orchestrator
// generates this file from pipeline.toml, so the two never drift apart.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"time"
)

// Names become directory names and are spliced unescaped into envelopes.
var validName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Duration accepts Go duration strings ("60s", "5m") in JSON.
type Duration struct{ time.Duration }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"60s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

type Source struct {
	Name    string            `json:"name"`
	Kind    string            `json:"kind"` // "poll" | "gharchive" | "sse" | "jetstream"
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
	// Extra query parameters; repeated keys are allowed (Jetstream wantedCollections).
	Params map[string][]string `json:"params,omitempty"`

	// poll
	Interval Duration `json:"interval,omitzero"`

	// gharchive: inclusive hour range, format "2006-01-02-15". Empty End = follow
	// live. Start "latest" = the newest hour that should already be published.
	Start string `json:"start,omitempty"`
	End   string `json:"end,omitempty"`

	// sse / jetstream: chunk rotation, idle reconnect, and how long a -once run lasts.
	RotateEvery  Duration `json:"rotate_every,omitzero"`
	RotateBytes  int64    `json:"rotate_bytes,omitempty"`
	IdleTimeout  Duration `json:"idle_timeout,omitzero"`
	OnceDuration Duration `json:"once_duration,omitzero"`
	// jetstream: resume at most this far back. Older cursors are clamped (the gap is
	// skipped) so a long downtime doesn't replay hours at link speed. 0 = no cap.
	MaxReplay Duration `json:"max_replay,omitzero"`

	// Per-source request budget. 0 means use Config.DefaultRatePerSec.
	RatePerSec float64 `json:"rate_per_sec,omitempty"`
}

type Config struct {
	StagingDir        string   `json:"staging_dir"`
	Workers           int      `json:"workers"`
	DefaultRatePerSec float64  `json:"default_rate_per_sec"`
	MaxRetries        int      `json:"max_retries"`
	RequestTimeout    Duration `json:"request_timeout"`
	MetricsInterval   Duration `json:"metrics_interval"`
	UserAgent         string   `json:"user_agent"`
	Sources           []Source `json:"sources"`

	// Disk guard: pause fetching when free space < MinFreeGB, or when DataDir
	// (everything the pipeline writes) grows past MaxDataGB.
	DataDir           string   `json:"data_dir"`
	MinFreeGB         float64  `json:"min_free_gb"`
	MaxDataGB         float64  `json:"max_data_gb"`
	DiskCheckInterval Duration `json:"disk_check_interval"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c := &Config{
		Workers:           4,
		DefaultRatePerSec: 2,
		MaxRetries:        5,
		RequestTimeout:    Duration{5 * time.Minute},
		MetricsInterval:   Duration{30 * time.Second},
		UserAgent:         "polyglot-pipeline-fetcher/0.1.0 (learning project)",
		MinFreeGB:         10,
		MaxDataGB:         20,
		DiskCheckInterval: Duration{10 * time.Second},
	}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if c.DataDir == "" {
		c.DataDir = c.StagingDir
	}
	for i := range c.Sources {
		s := &c.Sources[i]
		if s.RotateEvery.Duration == 0 {
			s.RotateEvery.Duration = 5 * time.Second
		}
		if s.RotateBytes == 0 {
			s.RotateBytes = 8 << 20
		}
		if s.IdleTimeout.Duration == 0 {
			s.IdleTimeout.Duration = 60 * time.Second
		}
		if s.OnceDuration.Duration == 0 {
			s.OnceDuration.Duration = 30 * time.Second
		}
	}
	return c, c.validate()
}

func (c *Config) validate() error {
	if c.StagingDir == "" {
		return fmt.Errorf("staging_dir is required")
	}
	if len(c.Sources) == 0 {
		return fmt.Errorf("no sources configured")
	}
	seen := map[string]bool{}
	for i, s := range c.Sources {
		if !validName.MatchString(s.Name) {
			return fmt.Errorf("sources[%d]: name %q must match %s", i, s.Name, validName)
		}
		if seen[s.Name] {
			return fmt.Errorf("duplicate source name %q", s.Name)
		}
		seen[s.Name] = true
		switch s.Kind {
		case "poll":
			if s.URL == "" || s.Interval.Duration <= 0 {
				return fmt.Errorf("source %q: poll needs url and interval", s.Name)
			}
		case "gharchive":
			if s.Start == "" {
				return fmt.Errorf("source %q: gharchive needs start", s.Name)
			}
		case "sse", "jetstream":
			if s.URL == "" {
				return fmt.Errorf("source %q: %s needs url", s.Name, s.Kind)
			}
		default:
			return fmt.Errorf("source %q: unknown kind %q", s.Name, s.Kind)
		}
	}
	return nil
}
