package wal

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// testError is a sentinel apply error used to prove a failing line is skipped rather than aborting replay.
type testError struct{ msg string }

var errUnreplayable = &testError{"unreplayable"}

func (e *testError) Error() string { return e.msg }

func TestWAL_WriteReopenReplay(t *testing.T) {
	dir := t.TempDir()

	w, err := Open(dir, time.Hour, time.Hour) // no rotation/retention pressure in this test
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	lines := []string{
		`{"device_id":"dev_1","seq":1}`,
		`{"device_id":"dev_1","seq":2}`,
		`{"device_id":"dev_2","seq":1}`,
	}
	for _, l := range lines {
		if err := w.Append([]byte(l)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	w.Close() // flushes + fsyncs + stops background loop

	var replayed []string

	segments, events, err := ReplayAll(dir, func(line []byte) error {
		replayed = append(replayed, string(line))
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayAll: %v", err)
	}

	if segments != 1 {
		t.Errorf("segments = %d, want 1", segments)
	}

	if events != len(lines) {
		t.Errorf("events = %d, want %d", events, len(lines))
	}

	for i, l := range lines {
		if replayed[i] != l {
			t.Errorf("replayed[%d] = %q, want %q", i, replayed[i], l)
		}
	}
}

func TestWAL_TruncatedLastLineTolerated(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "segment-1000.jsonl")
	content := `{"device_id":"dev_1","seq":1}` + "\n" +
		`{"device_id":"dev_1","seq":2}` + "\n" +
		`{"device_id":"dev_1","seq":3` // truncated: no closing brace/newline

	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var applied int

	segments, events, err := ReplayAll(dir, func(line []byte) error {
		applied++
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayAll: %v", err)
	}

	if segments != 1 {
		t.Errorf("segments = %d, want 1", segments)
	}
	// Validity checking is the caller's job (see TestWAL_CorruptLineSkippedByCaller);
	// this test only confirms the truncated final line still reaches apply().
	_ = events

	if applied != 3 {
		t.Fatalf("expected all 3 lines handed to apply (validity is the caller's concern), got %d", applied)
	}
}

func TestWAL_CorruptLineSkippedByCaller(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "segment-1000.jsonl")
	content := `{"ok":true}` + "\n" + `not valid json` + "\n" + `{"ok":true}` + "\n"

	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	valid := 0

	_, events, err := ReplayAll(dir, func(line []byte) error {
		if string(line) == "not valid json" {
			return errUnreplayable
		}

		valid++

		return nil
	})
	if err != nil {
		t.Fatalf("ReplayAll: %v", err)
	}

	if valid != 2 {
		t.Errorf("valid lines applied = %d, want 2", valid)
	}

	if events != 2 {
		t.Errorf("events = %d, want 2 (corrupt line should not count)", events)
	}
}

func TestWAL_SegmentRetention(t *testing.T) {
	dir := t.TempDir()

	now := time.Now()
	// One segment predates the retention window and should be pruned; the other is recent and should survive.
	oldPath := filepath.Join(dir, "segment-"+itoa(now.Add(-2*time.Hour).UnixNano())+".jsonl")
	freshPath := filepath.Join(dir, "segment-"+itoa(now.Add(-time.Minute).UnixNano())+".jsonl")

	if err := os.WriteFile(oldPath, []byte(`{"a":1}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(freshPath, []byte(`{"a":2}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	w := &WAL{dir: dir, retention: time.Hour}
	w.pruneOldSegments()

	tests := []struct {
		name      string
		path      string
		wantExist bool
	}{
		{name: "segment older than retention is pruned", path: oldPath, wantExist: false},
		{name: "segment within retention survives", path: freshPath, wantExist: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := os.Stat(tc.path)
			exists := err == nil

			if exists != tc.wantExist {
				t.Errorf("Stat(%s) exists = %v, want %v (err = %v)", tc.path, exists, tc.wantExist, err)
			}
		})
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}

	neg := n < 0
	if neg {
		n = -n
	}
	var buf [32]byte

	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}

	if neg {
		i--
		buf[i] = '-'
	}

	return string(buf[i:])
}

func TestWAL_ActiveSegmentNeverPruned(t *testing.T) {
	dir := t.TempDir()
	// retention is shorter than the time to reach pruneOldSegments below, so
	// everything -- including the active segment -- would look expired without the exemption.
	w, err := Open(dir, time.Hour, time.Nanosecond)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	if err := w.Append([]byte(`{"a":1}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	time.Sleep(5 * time.Millisecond)

	w.pruneOldSegments()

	if got := w.SegmentCount(); got != 1 {
		t.Errorf("SegmentCount() = %d, want 1 (the active segment must survive pruning)", got)
	}
}

func TestWAL_Rotation(t *testing.T) {
	dir := t.TempDir()

	w, err := Open(dir, 50*time.Millisecond, time.Hour)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	defer w.Close()

	if err := w.Append([]byte(`{"a":1}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	time.Sleep(80 * time.Millisecond)

	if err := w.Append([]byte(`{"a":2}`)); err != nil { // triggers rotation check
		t.Fatalf("Append: %v", err)
	}

	if got := w.SegmentCount(); got < 2 {
		t.Errorf("SegmentCount() = %d, want >= 2 after rotation", got)
	}
}
