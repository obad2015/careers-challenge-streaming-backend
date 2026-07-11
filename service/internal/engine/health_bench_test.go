package engine

import (
	"testing"
	"time"
)

// The hot path: one heartbeat write on a device with a full 5m window of history.
func BenchmarkApplyHeartbeat_SteadyState(b *testing.B) {
	now := time.Now()
	health := newDeviceHealth()

	for i := int64(299); i >= 0; i-- {
		ts := now.Add(-time.Duration(i) * time.Second)
		health.applyHeartbeat(Event{TSTime: ts, TS: ts.Format(time.RFC3339Nano), ReceivedAt: ts}, ts)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; b.Loop(); i++ {
		ts := now.Add(time.Duration(i) * time.Second)
		health.applyHeartbeat(Event{TSTime: ts, TS: "", ReceivedAt: ts}, ts)
	}
}

func BenchmarkAvailability(b *testing.B) {
	now := time.Now()
	health := newDeviceHealth()

	for i := int64(299); i >= 0; i-- {
		ts := now.Add(-time.Duration(i) * time.Second)
		health.applyHeartbeat(Event{TSTime: ts, TS: ts.Format(time.RFC3339Nano), ReceivedAt: ts}, ts)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		_ = health.availability(now)
	}
}
