package engine

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func fallEvent(deviceID, roomID string, ts time.Time, confidence float64) Event {
	c := confidence

	return Event{
		DeviceID:   deviceID,
		RoomID:     roomID,
		Type:       FallWarn,
		TS:         ts.Format(time.RFC3339Nano),
		TSTime:     ts,
		Confidence: &c,
	}
}

func TestAlarmStore_Dedup(t *testing.T) {
	base := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name          string
		falls         []Event
		wantAccepted  []bool // parallel to falls
		wantTotalDist int
	}{
		{
			// Identical ts and confidence, only seq differs: the generator's jitter shape.
			name: "exact-ts duplicate copies are deduped",
			falls: []Event{
				fallEvent("dev_1", "room_1", base, 0.9),
				fallEvent("dev_1", "room_1", base, 0.9),
				fallEvent("dev_1", "room_1", base, 0.9),
			},
			wantAccepted:  []bool{true, false, false},
			wantTotalDist: 1,
		},
		{
			// Confidence has only ~30 possible 2dp values, so it collides easily;
			// dedup must still key on ts, not on confidence.
			name: "two real falls 2s apart with colliding confidence are NOT deduped",
			falls: []Event{
				fallEvent("dev_1", "room_1", base, 0.85),
				fallEvent("dev_1", "room_1", base.Add(2*time.Second), 0.85),
			},
			wantAccepted:  []bool{true, true},
			wantTotalDist: 2,
		},
		{
			name: "different devices never dedup against each other",
			falls: []Event{
				fallEvent("dev_1", "room_1", base, 0.9),
				fallEvent("dev_2", "room_1", base, 0.9),
			},
			wantAccepted:  []bool{true, true},
			wantTotalDist: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			as := NewAlarmStore()
			distinct := 0

			for i, ev := range tc.falls {
				_, ok := as.TryAccept(ev)
				if ok != tc.wantAccepted[i] {
					t.Errorf("fall[%d]: accepted = %v, want %v", i, ok, tc.wantAccepted[i])
				}

				if ok {
					distinct++
				}
			}

			if distinct != tc.wantTotalDist {
				t.Errorf("distinct accepted = %d, want %d", distinct, tc.wantTotalDist)
			}
		})
	}
}

// TestAlarmStore_LoadLog_OutOfOrderIDs covers alarms.jsonl landing out of ID
// order (TryAccept releases mu before the log write): LoadLog must re-sort.
func TestAlarmStore_LoadLog_OutOfOrderIDs(t *testing.T) {
	base := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)
	mkLine := func(id uint64) string {
		a := Alarm{
			ID:       id,
			EventID:  "dev_1:line",
			DeviceID: "dev_1",
			RoomID:   "room_1",
			TS:       base.Format(time.RFC3339Nano),
		}

		b, err := json.Marshal(a)
		if err != nil {
			t.Fatalf("marshal alarm: %v", err)
		}

		return string(b)
	}

	// File order is 2, 1, 3 - out of ID order.
	logData := mkLine(2) + "\n" + mkLine(1) + "\n" + mkLine(3) + "\n"

	as := NewAlarmStore()

	loaded, err := as.LoadLog(strings.NewReader(logData))
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}

	if loaded != 3 {
		t.Fatalf("loaded = %d, want 3", loaded)
	}

	_, _, snapshot := as.Subscribe(1, 1)
	if len(snapshot) != 2 {
		t.Fatalf("snapshot len = %d, want 2", len(snapshot))
	}

	if snapshot[0].ID != 2 || snapshot[1].ID != 3 {
		t.Fatalf("snapshot IDs = [%d, %d], want [2, 3]", snapshot[0].ID, snapshot[1].ID)
	}
}

func TestAlarmStore_ReplayIdempotence(t *testing.T) {
	base := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)
	as := NewAlarmStore()

	ev := fallEvent("dev_1", "room_1", base, 0.9)

	alarm1, ok := as.TryAccept(ev)
	if !ok {
		t.Fatalf("first accept should succeed")
	}

	// Simulate WAL replay re-delivering the exact same event (same event_id):
	// must be skipped, not counted as a second alarm.
	_, ok = as.TryAccept(ev)
	if ok {
		t.Fatalf("replay of the same event should be idempotent, not accepted again")
	}

	alarms := as.Since(time.Time{})
	if len(alarms) != 1 {
		t.Fatalf("expected exactly 1 alarm after replay, got %d", len(alarms))
	}

	if alarms[0].ID != alarm1.ID || alarms[0].EventID != alarm1.EventID {
		t.Fatalf("alarm mismatch after replay: %+v vs %+v", alarms[0], alarm1)
	}
}

func TestAlarmStore_AlarmFields(t *testing.T) {
	base := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)
	as := NewAlarmStore()
	ev := fallEvent("dev_42", "room_7", base, 0.77)

	alarm, ok := as.TryAccept(ev)
	if !ok {
		t.Fatalf("expected accept")
	}

	if alarm.EventID != "dev_42:"+ev.TS {
		t.Errorf("event_id = %q, want deterministic device_id:ts form", alarm.EventID)
	}

	if alarm.TS != ev.TS {
		t.Errorf("alarm.TS = %q, want original device ts %q", alarm.TS, ev.TS)
	}

	if alarm.Confidence != 0.77 {
		t.Errorf("confidence = %v, want 0.77", alarm.Confidence)
	}

	if alarm.IngestedAt <= 0 {
		t.Errorf("ingested_at should be a positive epoch seconds value, got %v", alarm.IngestedAt)
	}
}
