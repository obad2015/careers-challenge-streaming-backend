package engine

import (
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

// A fall must reach the alarm store even when the event queue is completely
// full: a queued fall would sit behind up to 64k heartbeats under a 10x burst.
func TestEnqueue_FallBypassesSaturatedQueue(t *testing.T) {
	engine := New(nil)
	// Deliberately NOT started: no workers drain the queue, so it can be
	// filled to capacity and left there.

	for i := range queueCap {
		engine.Enqueue(heartbeat("dev_flood", time.Now().Add(time.Duration(i)*time.Millisecond)))
	}

	if got := engine.QueueDepth(); got != queueCap {
		t.Fatalf("queue depth = %d, want %d (queue should be saturated)", got, queueCap)
	}

	// With a full queue and no workers, this must not block.
	done := make(chan struct{})

	go func() {
		defer close(done)

		engine.Enqueue(fall("dev_faller", time.Now()))
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Enqueue(fall_warn) blocked on a full queue: falls must bypass backpressure")
	}

	if alarms := engine.Alarms.Since(time.Time{}); len(alarms) != 1 {
		t.Fatalf("alarms = %d, want 1 (the fall should be applied inline)", len(alarms))
	}
}

// A sustained flood of falls must not stop ordinary events from being
// applied, since falls never enter the queue and so cannot starve it.
func TestEnqueue_FallFloodDoesNotStarveHeartbeats(t *testing.T) {
	engine := New(nil)
	engine.Start()

	defer engine.Stop()

	stopFlood := make(chan struct{})
	floodDone := make(chan struct{})

	go func() {
		defer close(floodDone)

		for {
			select {
			case <-stopFlood:
				return
			default:
				engine.Enqueue(fall("dev_faller", time.Now()))
			}
		}
	}()

	engine.Enqueue(heartbeat("dev_beater", time.Now()))

	deadline := time.After(2 * time.Second)

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if _, _, found := engine.DeviceHealth("dev_beater", time.Now()); found {
				close(stopFlood)
				<-floodDone

				return
			}
		case <-deadline:
			close(stopFlood)
			<-floodDone
			t.Fatal("heartbeat was never applied while fall_warn flooded the engine")
		}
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
