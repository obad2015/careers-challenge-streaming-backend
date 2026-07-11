package engine

import (
	"math"
	"testing"
	"time"
)

func TestRoomStore_Occupancy(t *testing.T) {
	base := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)

	type presenceEvent struct {
		offset time.Duration // relative to base
		inRoom bool
	}

	tests := []struct {
		name       string
		events     []presenceEvent
		now        time.Duration // offset from base
		window     int
		wantInRoom bool
		wantPct    float64
		tolerance  float64
	}{
		{
			name:   "empty history",
			now:    0,
			window: 60,
		},
		{
			name: "occupied entire window",
			events: []presenceEvent{
				{-2 * time.Minute, true},
			},
			now:        0,
			window:     60,
			wantInRoom: true,
			wantPct:    1.0,
		},
		{
			name: "vacant entire window",
			events: []presenceEvent{
				{-2 * time.Minute, false},
			},
			now:        0,
			window:     60,
			wantInRoom: false,
			wantPct:    0.0,
		},
		{
			name: "half occupied window",
			events: []presenceEvent{
				{-2 * time.Minute, false},
				{-30 * time.Second, true},
			},
			now:        0,
			window:     60,
			wantInRoom: true,
			wantPct:    0.5,
			tolerance:  0.01,
		},
		{
			// current in_room must reflect the latest event even though the
			// window average is mostly "occupied" from an earlier state.
			name: "current in_room reflects latest event, distinct from window pct",
			events: []presenceEvent{
				{-2 * time.Hour, true},
				{-1 * time.Second, false},
			},
			now:        0,
			window:     60,
			wantInRoom: false,
			wantPct:    59.0 / 60.0,
			tolerance:  0.02,
		},
		{
			// Insert order is reversed from ts order: the -10s (vacant) point
			// is applied before the -90s (occupied) one.
			name: "late out-of-order event slots in by ts and fixes up the window",
			events: []presenceEvent{
				{-10 * time.Second, false},
				{-90 * time.Second, true},
			},
			now:        0,
			window:     60,
			wantInRoom: false,
			wantPct:    50.0 / 60.0,
			tolerance:  0.02,
		},
		{
			name: "state before window start carries in",
			events: []presenceEvent{
				{-10 * time.Minute, true}, // well before the 1m window
			},
			now:        0,
			window:     60,
			wantInRoom: true,
			wantPct:    1.0,
		},
		{
			name: "future-ts point is clamped to now",
			events: []presenceEvent{
				{-2 * time.Minute, false},
				{30 * time.Second, true}, // clock-skewed into the future
			},
			now:        0,
			window:     60,
			wantInRoom: true, // max-ts entry, even though in the future
			wantPct:    0.0,  // clamped to "now", so no occupied time has accrued yet
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rs := NewRoomStore()
			now := base.Add(tc.now)

			for _, e := range tc.events {
				rs.ApplyPresence("room_x", base.Add(e.offset), e.inRoom, now)
			}

			inRoom, pct := rs.Occupancy("room_x", tc.window, now)
			if inRoom != tc.wantInRoom {
				t.Errorf("in_room = %v, want %v", inRoom, tc.wantInRoom)
			}

			tol := tc.tolerance
			if tol == 0 {
				tol = 1e-9
			}

			if math.Abs(pct-tc.wantPct) > tol {
				t.Errorf("occupied_pct = %v, want %v (+/-%v)", pct, tc.wantPct, tol)
			}
		})
	}
}

func TestRoomStore_UnknownRoom(t *testing.T) {
	rs := NewRoomStore()

	inRoom, pct := rs.Occupancy("nope", 300, time.Now())
	if inRoom || pct != 0 {
		t.Fatalf("expected zero values for unknown room, got in_room=%v pct=%v", inRoom, pct)
	}
}
