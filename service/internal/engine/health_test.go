package engine

import (
	"math"
	"testing"
	"time"
)

func TestDeviceHealth_Availability(t *testing.T) {
	base := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		heartbeatSecs  []int // offsets in seconds relative to base (base = "now")
		wantAvail      float64
		wantLastTSSecs int // offset of the latest heartbeat, expected to win
	}{
		{
			name:          "no heartbeats",
			heartbeatSecs: nil,
			wantAvail:     0,
		},
		{
			name:           "steady 1Hz for the full window",
			heartbeatSecs:  secRange(-299, 0),
			wantAvail:      1.0,
			wantLastTSSecs: 0,
		},
		{
			name:           "half the window covered",
			heartbeatSecs:  secRange(-149, 0),
			wantAvail:      150.0 / 300.0,
			wantLastTSSecs: 0,
		},
		{
			name: "late heartbeat outside the window doesn't count but can still be the last-seen ts",
			// A heartbeat from 20 minutes ago must not count toward the 5m
			// window, but its ts still wins last_heartbeat_ts if it's newest.
			heartbeatSecs:  []int{-100, -1200},
			wantAvail:      1.0 / 300.0,
			wantLastTSSecs: -100, // -100 is newer (larger) than -1200
		},
		{
			name:           "duplicate seconds count once",
			heartbeatSecs:  []int{-10, -10, -10, -5},
			wantAvail:      2.0 / 300.0,
			wantLastTSSecs: -5,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newDeviceHealth()

			for _, sec := range tc.heartbeatSecs {
				ts := base.Add(time.Duration(sec) * time.Second)
				ev := Event{TSTime: ts, TS: ts.Format(time.RFC3339Nano)}
				h.applyHeartbeat(ev, base)
			}

			avail := h.availability(base)
			if math.Abs(avail-tc.wantAvail) > 1e-9 {
				t.Errorf("availability = %v, want %v", avail, tc.wantAvail)
			}

			if len(tc.heartbeatSecs) > 0 {
				wantTS := base.Add(time.Duration(tc.wantLastTSSecs) * time.Second).Format(time.RFC3339Nano)
				if h.lastHeartbeatTS != wantTS {
					t.Errorf("last_heartbeat_ts = %q, want %q", h.lastHeartbeatTS, wantTS)
				}
			}
		})
	}
}

// A device whose clock drifts still reports the availability it actually
// has, since heartbeat seconds are bucketed by the device's own ts.
func TestDeviceHealth_AvailabilityUnderClockSkew(t *testing.T) {
	tests := []struct {
		name string
		skew time.Duration
	}{
		{name: "no skew", skew: 0},
		{name: "device clock 30s ahead", skew: 30 * time.Second},
		{name: "device clock 30s behind", skew: -30 * time.Second},
		{name: "device clock badly ahead", skew: 90 * time.Second},
		{name: "device clock badly behind", skew: -90 * time.Second},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			health := newDeviceHealth()

			// A perfect 1Hz device: one heartbeat per second of SERVER time for
			// the whole window, each stamped with the device's skewed clock.
			for i := int64(299); i >= 0; i-- {
				serverTime := now.Add(-time.Duration(i) * time.Second)
				deviceTS := serverTime.Add(tc.skew)

				health.applyHeartbeat(Event{
					TSTime:     deviceTS,
					TS:         deviceTS.Format(time.RFC3339Nano),
					ReceivedAt: serverTime,
				}, serverTime)
			}

			if got := health.availability(now); got < 0.99 {
				t.Errorf("availability = %.3f, want ~1.0 for a healthy 1Hz device at skew %v", got, tc.skew)
			}
		})
	}
}

// A device that stops beating must decay to zero, even though its clock offset
// stays frozen at whatever it last was.
func TestDeviceHealth_SilentDeviceDecaysToZero(t *testing.T) {
	now := time.Now()
	health := newDeviceHealth()

	for i := int64(299); i >= 0; i-- {
		serverTime := now.Add(-time.Duration(i) * time.Second)
		deviceTS := serverTime.Add(30 * time.Second)

		health.applyHeartbeat(Event{
			TSTime:     deviceTS,
			TS:         deviceTS.Format(time.RFC3339Nano),
			ReceivedAt: serverTime,
		}, serverTime)
	}

	if got := health.availability(now); got < 0.99 {
		t.Fatalf("precondition: availability = %.3f, want ~1.0", got)
	}

	// Ten minutes later, having heard nothing further.
	if got := health.availability(now.Add(10 * time.Minute)); got != 0 {
		t.Errorf("availability after 10min silence = %.3f, want 0", got)
	}
}

// secRange returns the inclusive range [from, to] as a slice of ints.
func secRange(from, to int) []int {
	out := make([]int, 0, to-from+1)
	for s := from; s <= to; s++ {
		out = append(out, s)
	}

	return out
}
