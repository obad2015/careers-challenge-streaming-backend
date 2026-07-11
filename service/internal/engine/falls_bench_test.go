package engine

import (
	"testing"
	"time"
)

// The dedup path is the hot one during a jitter storm: the same fall arrives
// several times and every copy but the first is rejected.
func BenchmarkTryAccept_Duplicate(b *testing.B) {
	store := NewAlarmStore()
	confidence := 0.92
	event := Event{
		DeviceID:   "dev_0001",
		RoomID:     "room_14",
		Type:       FallWarn,
		TS:         time.Now().Format(time.RFC3339Nano),
		Confidence: &confidence,
	}

	store.TryAccept(event) // first one is accepted; the rest are duplicates

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		if _, ok := store.TryAccept(event); ok {
			b.Fatal("expected a duplicate")
		}
	}
}
