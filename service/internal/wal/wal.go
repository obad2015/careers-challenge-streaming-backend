// Package wal implements a write-ahead log (WAL): a segmented, time-retained,
// append-only log of raw event bytes, used to rebuild in-memory state after a
// restart.
//
// The durability mechanics -- buffered appends, group commit, fsync, rotation,
// tolerant replay -- come from internal/appendlog. What lives here is the policy
// the WAL adds on top: how segments are named, when they expire, and how the
// whole set is replayed oldest-first.
package wal

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/appendlog"
)

// WAL owns the active segment and prunes expired ones in the background.
type WAL struct {
	dir       string
	retention time.Duration

	log *appendlog.File

	stopCh chan struct{}
	doneCh chan struct{}
}

// segmentInfo pairs a segment path with the unix-nanosecond timestamp encoded
// in its filename.
type segmentInfo struct {
	path     string
	unixNano int64
}

const (
	// flushInterval is the group-commit tick, so a hard kill loses at most 100ms
	// of buffered events.
	flushInterval = 100 * time.Millisecond

	// retentionInterval is how often expired segments are swept. Retention is
	// measured in tens of minutes, so there is nothing to gain from checking
	// more often than this.
	retentionInterval = 5 * time.Second

	dirPerm = 0o755
)

// segmentPath names a segment for the instant it was opened. Nanosecond
// granularity, so two rotations within the same second cannot collide.
func segmentPath(dir string, at time.Time) string {
	return filepath.Join(dir, fmt.Sprintf("segment-%d.jsonl", at.UnixNano()))
}

// Open creates dir if needed, opens a fresh segment, and starts the background
// group-commit and retention loops.
//
// Call ReplayAll *first*: Open starts a new segment, and recovery has to read
// the old ones before the writer touches the directory.
func Open(dir string, rotateInterval, retention time.Duration) (*WAL, error) {
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return nil, err
	}

	log, err := appendlog.Open(segmentPath(dir, time.Now()), appendlog.Options{
		Name:           "wal",
		FlushInterval:  flushInterval,
		RotateInterval: rotateInterval,
		NextPath:       func(at time.Time) string { return segmentPath(dir, at) },
	})
	if err != nil {
		return nil, err
	}

	w := &WAL{
		dir:       dir,
		retention: retention,
		log:       log,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}

	go w.retentionLoop()

	return w, nil
}

// Append writes one event line to the active segment.
func (w *WAL) Append(line []byte) error {
	return w.log.Append(line)
}

// Close flushes, fsyncs, and stops the background loops.
func (w *WAL) Close() {
	close(w.stopCh)
	<-w.doneCh

	if err := w.log.Close(); err != nil {
		slog.Warn("wal: failed to close active segment", "error", err)
	}
}

func (w *WAL) retentionLoop() {
	ticker := time.NewTicker(retentionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.pruneOldSegments()
		case <-w.stopCh:
			close(w.doneCh)

			return
		}
	}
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
	activePath := ""
	if w.log != nil {
		activePath = w.log.Path()
	}

	segments, err := listSegments(w.dir)
	if err != nil {
		slog.Warn("wal: failed to list segments for retention", "error", err)
		return
	}

	cutoff := time.Now().Add(-w.retention).UnixNano()

	for _, segment := range segments {
		if segment.path == activePath {
			// Never remove the active segment: unlinking it under the open fd
			// would hide current writes from ReplayAll.
			continue
		}

		if segment.unixNano >= cutoff {
			continue
		}

		if err := os.Remove(segment.path); err != nil {
			slog.Warn("wal: failed to remove expired segment", "path", segment.path, "error", err)
		} else {
			slog.Info("wal: removed expired segment", "path", segment.path)
		}
	}
}

// SegmentCount reports the current number of segment files on disk, for the
// wal_segment_count gauge.
func (w *WAL) SegmentCount() int64 {
	segments, err := listSegments(w.dir)
	if err != nil {
		return 0
	}

	return int64(len(segments))
}

// ReplayAll reads every segment oldest-first, calling apply(line) for each line.
// A segment that fails mid-way is logged and the rest are still replayed: partial
// recovery beats none.
func ReplayAll(dir string, apply func(line []byte) error) (segments int, events int, err error) {
	segmentList, err := listSegments(dir)
	if err != nil {
		return 0, 0, err
	}

	for _, segment := range segmentList {
		n, scanErr := appendlog.Scan(segment.path, apply)
		events += n
		segments++

		if scanErr != nil {
			slog.Warn("wal: error replaying segment", "path", segment.path, "error", scanErr)
		}
	}

	return segments, events, nil
}
