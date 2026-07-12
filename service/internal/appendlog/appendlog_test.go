package appendlog

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// testError is a sentinel apply error used to prove a failing line is skipped
// rather than aborting the scan.
type testError struct{ msg string }

var errUnreplayable = &testError{"unreplayable"}

func (e *testError) Error() string { return e.msg }

// TestFile_WriteCloseScanRoundTrip covers the basic durability contract:
// every appended line -- including ones with embedded spaces and unicode --
// comes back byte-for-byte, in order, after Close.
func TestFile_WriteCloseScanRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")

	f, err := Open(path, Options{Name: "test", FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	lines := []string{
		`{"device_id":"dev_1","seq":1}`,
		`{"device_id":"dev_1","seq":2,"msg":"hello   world with  spaces"}`,
		`{"device_id":"dev_1","seq":3,"msg":"unicode: 火災警報器 🚨 café"}`,
	}

	for _, l := range lines {
		if err := f.Append([]byte(l)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var got []string

	count, err := Scan(path, func(line []byte) error {
		got = append(got, string(line))
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	if count != len(lines) {
		t.Fatalf("count = %d, want %d", count, len(lines))
	}

	for i, want := range lines {
		if got[i] != want {
			t.Errorf("line[%d] = %q, want %q", i, got[i], want)
		}
	}
}

// TestScan_TruncatedFinalLineTolerated simulates a hard kill mid-write: the
// last line has no closing content and no trailing newline. Every good line
// before it must still reach apply.
func TestScan_TruncatedFinalLineTolerated(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")
	content := `{"a":1}` + "\n" +
		`{"a":2}` + "\n" +
		`{"a":3` // truncated: no closing brace or trailing newline

	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var applied int

	count, err := Scan(path, func(line []byte) error {
		applied++
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	if applied != 3 {
		t.Fatalf("applied = %d, want 3 (truncated final line must still reach apply)", applied)
	}

	if count != 3 {
		t.Fatalf("count = %d, want 3", count)
	}
}

// TestScan_ApplyErrorSkipsLineOnly proves a single rejected line does not
// abort the scan: the lines around it still apply and count.
func TestScan_ApplyErrorSkipsLineOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")
	content := `{"ok":true}` + "\n" + `not valid json` + "\n" + `{"ok":true}` + "\n"

	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var good int

	count, err := Scan(path, func(line []byte) error {
		if string(line) == "not valid json" {
			return errUnreplayable
		}

		good++

		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	if good != 2 {
		t.Errorf("good lines applied = %d, want 2", good)
	}

	if count != 2 {
		t.Errorf("count = %d, want 2 (rejected line should not count)", count)
	}
}

// TestScanReader_EmptyAndBlankLines checks both an empty file and a file of
// only blank lines scan cleanly to zero, without ever calling apply.
func TestScanReader_EmptyAndBlankLines(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{name: "empty file", content: ""},
		{name: "only blank lines", content: "\n\n   \n\t\n"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			count, err := ScanReader(strings.NewReader(tc.content), func(line []byte) error {
				t.Fatalf("apply should not be called for blank content, got line %q", line)
				return nil
			})
			if err != nil {
				t.Fatalf("ScanReader: %v", err)
			}

			if count != 0 {
				t.Errorf("count = %d, want 0", count)
			}
		})
	}
}

// TestFile_RotationAcrossFiles rotates twice under a short RotateInterval and
// confirms Path() tracks the active file, NextPath is consulted each time,
// and every line appended -- across every file -- reads back.
func TestFile_RotationAcrossFiles(t *testing.T) {
	dir := t.TempDir()
	firstPath := filepath.Join(dir, "seg-0.jsonl")

	var generated []string

	seq := 0
	nextPath := func(_ time.Time) string {
		seq++
		p := filepath.Join(dir, fmt.Sprintf("seg-%d.jsonl", seq))
		generated = append(generated, p)

		return p
	}

	f, err := Open(firstPath, Options{
		Name:           "test",
		FlushInterval:  time.Hour,
		RotateInterval: 50 * time.Millisecond,
		NextPath:       nextPath,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := f.Append([]byte(`{"n":0}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	if got := f.Path(); got != firstPath {
		t.Fatalf("Path() = %q, want %q", got, firstPath)
	}

	time.Sleep(80 * time.Millisecond) // exceed RotateInterval

	if err := f.Append([]byte(`{"n":1}`)); err != nil { // triggers the first rotation
		t.Fatalf("Append: %v", err)
	}

	afterFirstRotate := f.Path()
	if afterFirstRotate == firstPath {
		t.Fatalf("Path() did not change after RotateInterval elapsed")
	}

	time.Sleep(80 * time.Millisecond)

	if err := f.Append([]byte(`{"n":2}`)); err != nil { // triggers a second rotation
		t.Fatalf("Append: %v", err)
	}

	afterSecondRotate := f.Path()
	if afterSecondRotate == afterFirstRotate {
		t.Fatalf("Path() did not change after the second RotateInterval elapsed")
	}

	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if len(generated) != 2 {
		t.Fatalf("NextPath called %d times, want 2", len(generated))
	}

	allPaths := append([]string{firstPath}, generated...)

	total := 0

	for _, p := range allPaths {
		n, err := Scan(p, func(line []byte) error { return nil })
		if err != nil {
			t.Fatalf("Scan(%s): %v", p, err)
		}

		total += n
	}

	if total != 3 {
		t.Fatalf("total lines across rotated files = %d, want 3", total)
	}
}

// TestFile_NoRotationWhenIntervalZero confirms RotateInterval == 0 means
// never rotate, regardless of how much time passes between appends.
func TestFile_NoRotationWhenIntervalZero(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")

	f, err := Open(path, Options{
		Name:          "test",
		FlushInterval: time.Hour,
		// RotateInterval left at zero: rotation must never trigger, so
		// NextPath is deliberately left nil to prove it's never called.
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	if err := f.Append([]byte(`{"n":0}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	time.Sleep(80 * time.Millisecond)

	if err := f.Append([]byte(`{"n":1}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	if got := f.Path(); got != path {
		t.Fatalf("Path() = %q, want unchanged %q", got, path)
	}
}

// TestFile_ConcurrentAppends drives N goroutines appending simultaneously and
// requires every line to appear exactly once, with no torn or interleaved
// lines. Run under -race: this is the property TryAccept depends on for
// id-ordered writes.
func TestFile_ConcurrentAppends(t *testing.T) {
	const (
		goroutines   = 20
		perGoroutine = 50
	)

	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")

	f, err := Open(path, Options{Name: "test", FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var wg sync.WaitGroup

	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()

			for i := 0; i < perGoroutine; i++ {
				line := fmt.Sprintf(`{"g":%d,"i":%d}`, g, i)
				if err := f.Append([]byte(line)); err != nil {
					t.Errorf("Append: %v", err)
				}
			}
		}(g)
	}

	wg.Wait()

	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	seen := make(map[string]int)

	count, err := Scan(path, func(line []byte) error {
		seen[string(line)]++
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	want := goroutines * perGoroutine
	if count != want {
		t.Fatalf("count = %d, want %d", count, want)
	}

	for g := 0; g < goroutines; g++ {
		for i := 0; i < perGoroutine; i++ {
			key := fmt.Sprintf(`{"g":%d,"i":%d}`, g, i)
			if seen[key] != 1 {
				t.Errorf("line %q seen %d times, want exactly 1", key, seen[key])
			}
		}
	}
}

// TestFile_DurableWithoutClose proves the group-commit tick -- not just
// Close -- makes lines durable: a separate handle can read them back once
// FlushInterval has elapsed, with no explicit flush from the writer.
func TestFile_DurableWithoutClose(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")

	f, err := Open(path, Options{Name: "test", FlushInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	if err := f.Append([]byte(`{"durable":true}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)

	for {
		count, err := Scan(path, func(line []byte) error { return nil })
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}

		if count == 1 {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("line not durable after flush interval, last count = %d", count)
		}

		time.Sleep(5 * time.Millisecond)
	}
}

// TestFile_CloseFlushesBuffered proves Close flushes and fsyncs whatever is
// still buffered, even when FlushInterval would never have ticked on its own.
func TestFile_CloseFlushesBuffered(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log.jsonl")

	f, err := Open(path, Options{Name: "test", FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := f.Append([]byte(`{"buffered":true}`)); err != nil {
		t.Fatalf("Append: %v", err)
	}

	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	count, err := Scan(path, func(line []byte) error { return nil })
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	if count != 1 {
		t.Fatalf("count = %d, want 1 (Close must flush buffered lines)", count)
	}
}
