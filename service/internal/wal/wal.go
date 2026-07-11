// Package wal implements a write-ahead log (WAL): an append-only, segmented,
// group-committed log of raw event bytes, used to rebuild in-memory state after a restart.
package wal

import (
	"bufio"
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// WAL owns the active segment file and rotates and prunes segments in the background.
type WAL struct {
	dir            string
	rotateInterval time.Duration
	retention      time.Duration

	mu           sync.Mutex
	file         *os.File
	writer       *bufio.Writer
	segmentStart time.Time

	stopCh chan struct{}
	doneCh chan struct{}
}

// segmentInfo pairs a segment path with the unix-nanosecond timestamp encoded in its filename.
type segmentInfo struct {
	path     string
	unixNano int64
}

const (
	flushInterval       = 100 * time.Millisecond
	retentionCheckEvery = 50 // ~5s at the 100ms flush tick

	dirPerm         = 0o755
	segmentFilePerm = 0o644

	// 1MB, not bufio's 4KB default: at ~50k events/s the default would force a
	// write() syscall roughly every 27 events while holding w.mu, the mutex all appends serialize on.
	segmentWriterBuffer = 1 << 20

	// Replay scanner starts at 64KB and tolerates lines up to 4MB rather than aborting the segment.
	replayScannerInitial = 64 * 1024
	replayScannerMax     = 4 * 1024 * 1024
)

// Open creates dir if needed, opens a fresh segment, and starts the background
// flush/fsync and retention loop. Call ReplayAll first for recovery: it must run before the fresh segment exists.
func Open(dir string, rotateInterval, retention time.Duration) (*WAL, error) {
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return nil, err
	}

	w := &WAL{
		dir:            dir,
		rotateInterval: rotateInterval,
		retention:      retention,
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
	}
	if err := w.openNewSegmentLocked(time.Now()); err != nil {
		return nil, err
	}

	go w.loop()

	return w, nil
}

func (w *WAL) openNewSegmentLocked(now time.Time) error {
	// Nanosecond granularity so two rotations in the same second can't collide.
	path := filepath.Join(w.dir, fmt.Sprintf("segment-%d.jsonl", now.UnixNano()))

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, segmentFilePerm)
	if err != nil {
		return err
	}

	w.file = file
	// See segmentWriterBuffer for why this is 1MB and not bufio's 4KB default.
	w.writer = bufio.NewWriterSize(file, segmentWriterBuffer)
	w.segmentStart = now

	return nil
}

// Append writes one event line to the current segment; writes are buffered
// and group-committed every 100ms, so a hard kill loses at most that window.
func (w *WAL) Append(line []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.writer.Write(line); err != nil {
		return err
	}

	if err := w.writer.WriteByte('\n'); err != nil {
		return err
	}

	if time.Since(w.segmentStart) >= w.rotateInterval {
		if err := w.rotateLocked(); err != nil {
			return err
		}
	}

	return nil
}

func (w *WAL) rotateLocked() error {
	if err := w.writer.Flush(); err != nil {
		return err
	}

	if err := w.file.Sync(); err != nil {
		return err
	}

	if err := w.file.Close(); err != nil {
		return err
	}

	return w.openNewSegmentLocked(time.Now())
}

// flushAndSyncLocked group-commits the active segment. A failure is logged
// loudly rather than swallowed: silence here would leave the service looking healthy with no durability guarantee.
func (w *WAL) flushAndSyncLocked() {
	if err := w.writer.Flush(); err != nil {
		slog.Error("wal: flush failed, buffered events are not durable", "error", err)
		return
	}

	if err := w.file.Sync(); err != nil {
		slog.Error("wal: fsync failed, buffered events are not durable", "error", err)
	}
}

func (w *WAL) loop() {
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	ticks := 0

	for {
		select {
		case <-ticker.C:
			w.mu.Lock()
			w.flushAndSyncLocked()
			w.mu.Unlock()

			ticks++
			if ticks%retentionCheckEvery == 0 {
				w.pruneOldSegments()
			}
		case <-w.stopCh:
			w.mu.Lock()
			w.flushAndSyncLocked()

			if err := w.file.Close(); err != nil {
				slog.Warn("wal: failed to close active segment on shutdown", "error", err)
			}

			w.mu.Unlock()
			close(w.doneCh)

			return
		}
	}
}

// Close flushes, fsyncs, and stops the background loop.
func (w *WAL) Close() {
	close(w.stopCh)
	<-w.doneCh
}

func listSegments(dir string) ([]segmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}
	var segments []segmentInfo

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "segment-") || !strings.HasSuffix(name, ".jsonl") {
			continue
		}

		numStr := strings.TrimSuffix(strings.TrimPrefix(name, "segment-"), ".jsonl")

		unixNano, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil {
			continue
		}

		segments = append(segments, segmentInfo{path: filepath.Join(dir, name), unixNano: unixNano})
	}

	sort.Slice(segments, func(i, j int) bool { return segments[i].unixNano < segments[j].unixNano })

	return segments, nil
}

func (w *WAL) pruneOldSegments() {
	w.mu.Lock()

	var activePath string
	if w.file != nil {
		activePath = w.file.Name()
	}
	w.mu.Unlock()

	segments, err := listSegments(w.dir)
	if err != nil {
		slog.Warn("wal: failed to list segments for retention", "error", err)
		return
	}

	cutoff := time.Now().Add(-w.retention).UnixNano()

	for _, segment := range segments {
		if segment.path == activePath {
			// Never remove the active segment: unlinking it under the open fd would hide current writes from ReplayAll.
			continue
		}

		if segment.unixNano < cutoff {
			if err := os.Remove(segment.path); err != nil {
				slog.Warn("wal: failed to remove expired segment", "path", segment.path, "error", err)
			} else {
				slog.Info("wal: removed expired segment", "path", segment.path)
			}
		}
	}
}

// SegmentCount reports the current number of segment files on disk, for the wal_segment_count gauge.
func (w *WAL) SegmentCount() int64 {
	segments, err := listSegments(w.dir)
	if err != nil {
		return 0
	}

	return int64(len(segments))
}

// ReplayAll reads every segment oldest-first, calling apply(line) for each
// line; a line that fails to apply, including a truncated final line from a hard kill, is logged and skipped rather than fatal.
func ReplayAll(dir string, apply func(line []byte) error) (segments int, events int, err error) {
	segmentList, err := listSegments(dir)
	if err != nil {
		return 0, 0, err
	}

	for _, segment := range segmentList {
		n, replayErr := replaySegment(segment.path, apply)
		events += n
		segments++

		if replayErr != nil {
			slog.Warn("wal: error replaying segment", "path", segment.path, "error", replayErr)
		}
	}

	return segments, events, nil
}

func replaySegment(path string, apply func(line []byte) error) (int, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, replayScannerInitial), replayScannerMax)

	count := 0

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		if err := apply(line); err != nil {
			slog.Warn("wal: skipping corrupt/unreplayable line", "path", path, "error", err)
			continue
		}

		count++
	}

	return count, scanner.Err()
}
