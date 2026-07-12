package engine

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

func heartbeat(deviceID string, ts time.Time) Event {
	return Event{
		DeviceID: deviceID,
		RoomID:   "room_1",
		Type:     Heartbeat,
		TS:       ts.Format(time.RFC3339Nano),
		TSTime:   ts,
	}
}

func fall(deviceID string, ts time.Time) Event {
	confidence := 0.9

	return Event{
		DeviceID:   deviceID,
		RoomID:     "room_1",
		Type:       FallWarn,
		TS:         ts.Format(time.RFC3339Nano),
		TSTime:     ts,
		Confidence: &confidence,
		ReceivedAt: time.Now(),
	}
}

// Apply is synchronous, which is what lets ingest promise a fall is on the SSE
// feed before it returns 202. Made async, the latency budget would quietly
// depend on goroutine scheduling.
func TestApply_FallIsVisibleImmediately(t *testing.T) {
	engine := New(nil)

	engine.Apply(fall("dev_faller", time.Now()), time.Now())

	if alarms := engine.Alarms.Since(time.Time{}); len(alarms) != 1 {
		t.Fatalf("alarms = %d, want 1 immediately after Apply returned", len(alarms))
	}
}

// Ingest applies on the HTTP goroutine, so many handlers hit one Engine at once.
// Every event must land exactly once: no drops under contention, no lost device.
func TestApply_ConcurrentIngestLosesNothing(t *testing.T) {
	const (
		goroutines      = 32
		fallsPerRoutine = 25
	)

	engine := New(nil)
	base := time.Now()

	var wg sync.WaitGroup

	for g := range goroutines {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for i := range fallsPerRoutine {
				// Distinct device+ts, so none of these should dedup against another.
				ts := base.Add(time.Duration(i) * time.Second)
				engine.Apply(fall("dev_"+strconv.Itoa(g), ts), time.Now())

				engine.Apply(heartbeat("dev_"+strconv.Itoa(g), ts), time.Now())
			}
		}()
	}

	wg.Wait()

	if got, want := len(engine.Alarms.Since(time.Time{})), goroutines*fallsPerRoutine; got != want {
		t.Errorf("alarms = %d, want %d: concurrent Apply dropped or duplicated falls", got, want)
	}

	for g := range goroutines {
		if _, _, found := engine.DeviceHealth("dev_"+strconv.Itoa(g), time.Now()); !found {
			t.Errorf("dev_%d has no health: its heartbeats were lost under contention", g)
		}
	}
}

// Sensor jitter resends a fall with an identical ts. Even applied concurrently
// from many goroutines, those must collapse to exactly one alarm.
func TestApply_ConcurrentDuplicateFallsDedupToOne(t *testing.T) {
	engine := New(nil)
	ts := time.Now()

	var wg sync.WaitGroup

	for range 64 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			engine.Apply(fall("dev_jitter", ts), time.Now())
		}()
	}

	wg.Wait()

	if got := len(engine.Alarms.Since(time.Time{})); got != 1 {
		t.Fatalf("alarms = %d, want 1: the same fall deduped to more than one alarm", got)
	}
}

// Apply is the shared path for live ingest and WAL replay, so applying the
// same events in any order must land on the same state.
func TestApply_IsOrderIndependent(t *testing.T) {
	now := time.Now()

	forward := New(nil)
	reverse := New(nil)

	events := []Event{
		heartbeat("dev_1", now.Add(-3*time.Second)),
		heartbeat("dev_1", now.Add(-2*time.Second)),
		heartbeat("dev_1", now.Add(-1*time.Second)),
	}

	for _, event := range events {
		forward.Apply(event, now)
	}

	for i := len(events) - 1; i >= 0; i-- {
		reverse.Apply(events[i], now)
	}

	forwardTS, forwardAvail, _ := forward.DeviceHealth("dev_1", now)
	reverseTS, reverseAvail, _ := reverse.DeviceHealth("dev_1", now)

	if forwardTS != reverseTS {
		t.Errorf("last_heartbeat_ts depends on apply order: %q vs %q", forwardTS, reverseTS)
	}

	if forwardAvail != reverseAvail {
		t.Errorf("availability depends on apply order: %v vs %v", forwardAvail, reverseAvail)
	}
}
