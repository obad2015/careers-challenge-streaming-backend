package engine

import (
	"sync"
	"time"
)

// deviceHealth tracks the latest heartbeat and which seconds saw one. Seconds
// are bucketed by the device's own ts, so a late heartbeat lands correctly.
type deviceHealth struct {
	mu sync.Mutex

	lastHeartbeatTS   string
	lastHeartbeatTime time.Time

	// clockOffset is the device's clock minus the server's. Availability is
	// evaluated in it because heartbeat seconds bucket by device ts and drift ±30s.
	clockOffset time.Duration

	// beats is a circular bitset over epoch-seconds (second s sets bit
	// s%beatRingSeconds); it self-expires as maxSec advances.
	beats    [beatRingWords]uint64
	maxSec   int64
	seenBeat bool
}

// DeviceStore maps device_id -> health. Each device carries its own lock, so
// writers only contend on the device they are updating.
type DeviceStore struct {
	devices *store[deviceHealth]
}

const (
	availabilityWindow  = 300 * time.Second
	availabilitySeconds = int64(availabilityWindow / time.Second)

	// beatRingSeconds spans the circular bitset: a power of two comfortably
	// above the 300s window, so clock skew can't push it out of the ring.
	beatRingSeconds = 512
	beatRingMask    = beatRingSeconds - 1
	beatRingWords   = beatRingSeconds / wordBits

	// Indexing within the bitset: slot>>wordShift picks the uint64, slot&wordMask
	// picks the bit inside it.
	wordBits  = 64
	wordShift = 6
	wordMask  = wordBits - 1
)

func NewDeviceStore() *DeviceStore {
	return &DeviceStore{devices: newStore[deviceHealth]()}
}

// ApplyHeartbeat records one heartbeat for a device.
func (ds *DeviceStore) ApplyHeartbeat(deviceID string, event Event, now time.Time) {
	device := ds.devices.getOrCreate(deviceID)

	device.mu.Lock()
	defer device.mu.Unlock()

	device.applyHeartbeat(event, now)
}

// Health returns (last_heartbeat_ts, availability_5m, found).
func (ds *DeviceStore) Health(deviceID string, now time.Time) (string, float64, bool) {
	device, ok := ds.devices.get(deviceID)
	if !ok {
		return "", 0, false
	}

	device.mu.Lock()
	defer device.mu.Unlock()

	return device.lastHeartbeatTS, device.availability(now), true
}

func newDeviceHealth() *deviceHealth {
	return &deviceHealth{}
}

func (h *deviceHealth) applyHeartbeat(event Event, _ time.Time) {
	if event.TSTime.After(h.lastHeartbeatTime) {
		h.lastHeartbeatTime = event.TSTime
		h.lastHeartbeatTS = event.TS

		// ReceivedAt is zero for WAL-replayed events, so replay leaves the
		// last known offset alone.
		if !event.ReceivedAt.IsZero() {
			h.clockOffset = event.TSTime.Sub(event.ReceivedAt)
		}
	}

	h.recordSecond(event.TSTime.Unix())
}

// recordSecond marks one epoch-second as having seen a heartbeat. O(1): the
// only work beyond a bit-set is clearing the seconds the ring just wrapped past.
func (h *deviceHealth) recordSecond(sec int64) {
	if !h.seenBeat {
		h.seenBeat = true
		h.maxSec = sec
	}

	if sec > h.maxSec {
		h.advanceTo(sec)
	}

	// Older than the ring: it can never be inside the window again.
	if sec <= h.maxSec-beatRingSeconds {
		return
	}

	slot := sec & beatRingMask
	h.beats[slot>>wordShift] |= 1 << uint(slot&wordMask)
}

// advanceTo moves the newest-second marker forward, clearing the bits for the
// seconds that just wrapped so a stale bit can never read as a live one.
func (h *deviceHealth) advanceTo(newMax int64) {
	if newMax-h.maxSec >= beatRingSeconds {
		h.beats = [beatRingWords]uint64{} // the ring wrapped entirely
		h.maxSec = newMax

		return
	}

	for sec := h.maxSec + 1; sec <= newMax; sec++ {
		slot := sec & beatRingMask
		h.beats[slot>>wordShift] &^= 1 << uint(slot&wordMask)
	}

	h.maxSec = newMax
}

// availability is the fraction of the last 5 minutes, measured on the
// device's own clock, that saw at least one heartbeat, capped at 1.0.
func (h *deviceHealth) availability(now time.Time) float64 {
	if !h.seenBeat {
		return 0
	}

	end := now.Add(h.clockOffset).Unix()
	start := end - availabilitySeconds

	// Never read above maxSec: a stalled device has it frozen while the window
	// slides on, which is exactly how availability decays to zero.
	high := min(end, h.maxSec)
	low := max(start+1, h.maxSec-beatRingSeconds+1)

	count := 0

	for sec := low; sec <= high; sec++ {
		slot := sec & beatRingMask
		if h.beats[slot>>wordShift]&(1<<uint(slot&wordMask)) != 0 {
			count++
		}
	}

	return min(float64(count)/float64(availabilitySeconds), 1.0)
}
