// Package stage writes staging chunks per contracts/FORMAT.md §1.
//
// Every chunk is written to "<name>.tmp" and renamed into place on Commit,
// so the C++ consumer only ever sees complete files. Chunks are either plain
// "*.jsonl" or gzip'd "*.jsonl.gz". Bulk archive sources use gzip, which
// cuts staging disk use about 7×.
package stage

import (
	"bufio"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type Dir struct{ root string }

func Open(root string) (*Dir, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &Dir{root: root}, nil
}

func (d *Dir) Root() string { return d.root }

// CleanTmp removes *.tmp files left behind by a crash. Call it once at startup.
func (d *Dir) CleanTmp() (int, error) {
	n := 0
	err := filepath.WalkDir(d.root, func(p string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !e.IsDir() && strings.HasSuffix(p, ".tmp") {
			if err := os.Remove(p); err == nil {
				n++
			}
		}
		return nil
	})
	return n, err
}

// Done reports whether an idempotent key was already committed.
func (d *Dir) Done(src, key string) bool {
	_, err := os.Stat(filepath.Join(d.root, src, ".done", key))
	return err == nil
}

// ReadCursor returns a stream source's last committed resume cursor, or "".
func (d *Dir) ReadCursor(src string) string {
	b, err := os.ReadFile(filepath.Join(d.root, src, ".cursor"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func (d *Dir) WriteCursor(src, cursor string) error {
	p := filepath.Join(d.root, src, ".cursor")
	if err := os.WriteFile(p+".tmp", []byte(cursor+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(p+".tmp", p)
}

type Options struct {
	MarkDone bool // write <src>/.done/<key> on commit (idempotent archive jobs)
	Gzip     bool // write .jsonl.gz instead of .jsonl
}

// Chunk is one in-progress staging file. It is not safe for concurrent use.
type Chunk struct {
	dir        *Dir
	src, key   string
	fetchedNs  int64
	opts       Options
	f          *os.File
	zw         *gzip.Writer
	w          *bufio.Writer
	tmp, final string
	scratch    []byte
	Opened     time.Time
	Records    int
	Bytes      int64 // uncompressed envelope bytes
}

func (d *Dir) Begin(src, key string, fetchedNs int64, opts Options) (*Chunk, error) {
	sub := filepath.Join(d.root, src)
	if err := os.MkdirAll(sub, 0o755); err != nil {
		return nil, err
	}
	ext := ".jsonl"
	if opts.Gzip {
		ext = ".jsonl.gz"
	}
	final := filepath.Join(sub, fmt.Sprintf("%019d-%s%s", fetchedNs, key, ext))
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	c := &Chunk{
		dir: d, src: src, key: key, fetchedNs: fetchedNs, opts: opts,
		f: f, tmp: tmp, final: final, Opened: time.Now(),
	}
	var sink io.Writer = f
	if opts.Gzip {
		// BestSpeed: Go spends ~1 core per ~150 MB/s here, versus a ~10 MB/s link.
		c.zw, _ = gzip.NewWriterLevel(f, gzip.BestSpeed)
		sink = c.zw
	}
	c.w = bufio.NewWriterSize(sink, 1<<20)
	return c, nil
}

// WriteEnvelope appends one envelope that uses the chunk's own key and fetch time.
func (c *Chunk) WriteEnvelope(payload []byte) error {
	return c.WriteEvent(c.key, c.fetchedNs, payload)
}

// WriteEvent appends one envelope line with a per-event key and receive time
// (streams). The payload must be single-line JSON and is not re-encoded.
func (c *Chunk) WriteEvent(key string, fetchedNs int64, payload []byte) error {
	// {"src":..,"key":..,"fetched_at_ns":..,"payload":<raw>}\n
	b := append(c.scratch[:0], `{"src":`...)
	b = AppendJSONString(b, c.src)
	b = append(b, `,"key":`...)
	b = AppendJSONString(b, key)
	b = append(b, `,"fetched_at_ns":`...)
	b = strconv.AppendInt(b, fetchedNs, 10)
	b = append(b, `,"payload":`...)
	c.scratch = b
	if _, err := c.w.Write(b); err != nil {
		return err
	}
	if _, err := c.w.Write(payload); err != nil {
		return err
	}
	if _, err := c.w.WriteString("}\n"); err != nil {
		return err
	}
	c.Records++
	c.Bytes += int64(len(b) + len(payload) + 2)
	return nil
}

// Commit flushes, fsyncs, and atomically publishes the chunk.
func (c *Chunk) Commit() error {
	err := c.w.Flush()
	if c.zw != nil {
		err = errors.Join(err, c.zw.Close())
	}
	err = errors.Join(err, c.f.Sync(), c.f.Close())
	if err != nil {
		os.Remove(c.tmp)
		return err
	}
	if c.Records == 0 { // nothing to hand to C++
		return os.Remove(c.tmp)
	}
	if err := os.Rename(c.tmp, c.final); err != nil {
		return err
	}
	if c.opts.MarkDone {
		doneDir := filepath.Join(c.dir.root, c.src, ".done")
		if err := os.MkdirAll(doneDir, 0o755); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(doneDir, c.key), nil, 0o644)
	}
	return nil
}

// Abort discards the chunk. Calling it after Commit is a no-op.
func (c *Chunk) Abort() {
	c.f.Close()
	os.Remove(c.tmp)
}

// AppendJSONString appends s as a JSON string literal. Invalid UTF-8 becomes U+FFFD.
func AppendJSONString(b []byte, s string) []byte {
	const hex = "0123456789abcdef"
	b = append(b, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			switch {
			case c == '"' || c == '\\':
				b = append(b, '\\', c)
			case c < 0x20:
				b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			default:
				b = append(b, c)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b = append(b, `�`...)
		} else {
			b = append(b, s[i:i+size]...)
		}
		i += size
	}
	return append(b, '"')
}

// ---- rotation (streams) --------------------------------------------------------

// Rotator batches a continuous event stream into chunks. A chunk is committed
// once it is MaxAge old or MaxBytes big, whichever comes first. After each
// commit, the newest event's cursor is persisted, so a restart resumes from
// there. Delivery is at-least-once, and downstream dedupes.
type Rotator struct {
	Dir      *Dir
	Src      string
	MaxAge   time.Duration
	MaxBytes int64
	Opts     Options
	OnCommit func(*Chunk)

	cur        *Chunk
	lastCursor string
}

func (r *Rotator) Write(cursor string, fetchedNs int64, payload []byte) error {
	if r.cur == nil {
		c, err := r.Dir.Begin(r.Src, "live", fetchedNs, r.Opts)
		if err != nil {
			return err
		}
		r.cur = c
	}
	if err := r.cur.WriteEvent(cursor, fetchedNs, payload); err != nil {
		return err
	}
	if cursor != "" {
		r.lastCursor = cursor
	}
	if r.cur.Bytes >= r.MaxBytes {
		return r.Flush()
	}
	return nil
}

// Tick commits the open chunk once it's old enough. Call it periodically.
func (r *Rotator) Tick() error {
	if r.cur != nil && time.Since(r.cur.Opened) >= r.MaxAge {
		return r.Flush()
	}
	return nil
}

func (r *Rotator) Flush() error {
	c := r.cur
	if c == nil {
		return nil
	}
	r.cur = nil
	if err := c.Commit(); err != nil {
		return err
	}
	if r.OnCommit != nil && c.Records > 0 {
		r.OnCommit(c)
	}
	if r.lastCursor != "" {
		return r.Dir.WriteCursor(r.Src, r.lastCursor)
	}
	return nil
}

func (r *Rotator) Abort() {
	if r.cur != nil {
		r.cur.Abort()
		r.cur = nil
	}
}
