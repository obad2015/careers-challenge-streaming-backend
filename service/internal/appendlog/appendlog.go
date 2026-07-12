// Package appendlog implements the append-only line log that both the
// write-ahead log and the alarm log are built from: buffered appends,
// group-committed on a ticker, optionally rotated, and scanned back
// line-by-line at boot.
//
// It deliberately knows nothing about events, alarms, segments or retention.
// Those policies live in the packages that own them; what is shared here is the
// durability mechanism, which is fiddly enough that having two copies of it was
// a standing invitation for them to drift apart.
package appendlog

import (
	"bufio"
	"bytes"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"
)

// Options configures a File.
type Options struct {
	// Name labels this log in error messages ("wal", "alarm log").
	Name string

	// FlushInterval is the group-commit tick: buffered lines are flushed and
	// fsynced this often, never synchronously per append. A hard kill loses at
	// most this window.
	FlushInterval time.Duration

	// RotateInterval, if non-zero, rolls onto a new file (named by NextPath)
	// once the active one is this old. Zero means the file never rotates.
	RotateInterval time.Duration

	// NextPath names the file to roll onto. Required when RotateInterval > 0.
	NextPath func(at time.Time) string
}

// File is an append-only line log. Appends are buffered and group-committed by
// a background goroutine, so a slow disk never sits on the ingest path.
type File struct {
	opts Options

	mu      sync.Mutex
	file    *os.File
	writer  *bufio.Writer
	started time.Time

	stopCh chan struct{}
	doneCh chan struct{}
}

const (
	filePerm = 0o644

	// writerBuffer batches appends into megabyte-sized write() syscalls. At the
	// 50k events/s burst target, bufio's 4KB default would force a syscall
	// roughly every 27 events while holding mu -- the lock every append
	// serializes on.
	writerBuffer = 1 << 20

	// A truncated final line from a hard kill must not abort the scan, so the
	// scanner starts at 64KB and tolerates lines up to 4MB.
	scannerInitial = 64 * 1024
	scannerMax     = 4 * 1024 * 1024
)

// Open opens path for appending, creating it if needed, and starts the
// group-commit loop. Close stops it.
func Open(path string, opts Options) (*File, error) {
	f := &File{
		opts:   opts,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	if err := f.openLocked(path, time.Now()); err != nil {
		return nil, err
	}

	go f.loop()

	return f, nil
}

func (f *File) openLocked(path string, now time.Time) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, filePerm)
	if err != nil {
		return err
	}

	f.file = file
	f.writer = bufio.NewWriterSize(file, writerBuffer)
	f.started = now

	return nil
}

// Append buffers one line; a trailing newline is added. The line lands in the
// active file, and only then is rotation considered, so a rotation can never
// strand the line that triggered it.
func (f *File) Append(line []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, err := f.writer.Write(line); err != nil {
		return err
	}

	if err := f.writer.WriteByte('\n'); err != nil {
		return err
	}

	if f.opts.RotateInterval > 0 && time.Since(f.started) >= f.opts.RotateInterval {
		return f.rotateLocked()
	}

	return nil
}

func (f *File) rotateLocked() error {
	if err := f.writer.Flush(); err != nil {
		return err
	}

	if err := f.file.Sync(); err != nil {
		return err
	}

	if err := f.file.Close(); err != nil {
		return err
	}

	now := time.Now()

	return f.openLocked(f.opts.NextPath(now), now)
}

// Path reports the file currently being appended to. It changes on rotation.
func (f *File) Path() string {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.file == nil {
		return ""
	}

	return f.file.Name()
}

// commitLocked group-commits the buffer. A failure is logged loudly rather than
// swallowed: silence here would leave the service looking healthy while its
// durability guarantee is gone.
func (f *File) commitLocked() {
	if err := f.writer.Flush(); err != nil {
		slog.Error("appendlog: flush failed, buffered lines are not durable",
			"log", f.opts.Name, "error", err)

		return
	}

	if err := f.file.Sync(); err != nil {
		slog.Error("appendlog: fsync failed, buffered lines are not durable",
			"log", f.opts.Name, "error", err)
	}
}

func (f *File) loop() {
	ticker := time.NewTicker(f.opts.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			f.mu.Lock()
			f.commitLocked()
			f.mu.Unlock()
		case <-f.stopCh:
			f.mu.Lock()
			f.commitLocked()

			if err := f.file.Close(); err != nil {
				slog.Warn("appendlog: failed to close on shutdown",
					"log", f.opts.Name, "error", err)
			}

			f.mu.Unlock()
			close(f.doneCh)

			return
		}
	}
}

// Close flushes, fsyncs, and stops the group-commit loop.
func (f *File) Close() error {
	close(f.stopCh)
	<-f.doneCh

	return nil
}

// Scan reads path line by line. See ScanReader.
func Scan(path string, apply func(line []byte) error) (int, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	return scan(file, path, apply)
}

// ScanReader reads r line by line, calling apply for each non-empty line and
// returning the number that applied cleanly.
//
// A line apply rejects -- a corrupt line, or the truncated final line left by a
// hard kill -- is logged and skipped rather than aborting the scan. Recovery
// that gives up on the last partial write would throw away every good line
// behind it.
func ScanReader(r io.Reader, apply func(line []byte) error) (int, error) {
	return scan(r, "", apply)
}

func scan(r io.Reader, path string, apply func(line []byte) error) (int, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, scannerInitial), scannerMax)

	count := 0

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		if err := apply(line); err != nil {
			slog.Warn("appendlog: skipping unreplayable line", "path", path, "error", err)
			continue
		}

		count++
	}

	return count, scanner.Err()
}
