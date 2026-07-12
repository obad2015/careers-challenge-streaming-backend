package engine

import (
	"slices"
	"sort"
	"sync"
	"time"
)

type presencePoint struct {
	ts     time.Time
	inRoom bool
}

// roomState holds one room's ts-sorted presence history, under its own lock
// since multiple devices (from different ingest workers) can share a room.
type roomState struct {
	mu     sync.Mutex
	points []presencePoint
}

// RoomStore holds presence history per room.
type RoomStore struct {
	rooms *store[roomState]
}

// retentionHorizon is how far back presence points are kept: 70min, so a
// "state at window start" lookup always has an anchor at the 1h max window.
const retentionHorizon = 70 * time.Minute

func NewRoomStore() *RoomStore {
	return &RoomStore{rooms: newStore[roomState]()}
}

// ApplyPresence inserts a presence point in ts order, so late events slot
// into the right place, and prunes anything older than the retention horizon.
func (rs *RoomStore) ApplyPresence(roomID string, ts time.Time, inRoom bool, now time.Time) {
	room := rs.rooms.getOrCreate(roomID)
	room.mu.Lock()
	defer room.mu.Unlock()

	// Binary insert, not append: an offline device replays events whose ts
	// predates what is here. In the in-order case this is just an append.
	idx := sort.Search(len(room.points), func(i int) bool { return !room.points[i].ts.Before(ts) })
	room.points = slices.Insert(room.points, idx, presencePoint{ts: ts, inRoom: inRoom})

	rs.pruneLocked(room, now)
}

func (rs *RoomStore) pruneLocked(room *roomState, now time.Time) {
	horizon := now.Add(-retentionHorizon)
	lastAtOrBefore := -1

	for i, p := range room.points {
		if !p.ts.After(horizon) {
			lastAtOrBefore = i
		} else {
			break
		}
	}

	if lastAtOrBefore > 0 {
		room.points = room.points[lastAtOrBefore:]
	}
}

// Occupancy returns the current in_room state (the max-ts point, regardless
// of window) and the fraction of windowSeconds the room was occupied.
func (rs *RoomStore) Occupancy(roomID string, windowSeconds int, now time.Time) (inRoom bool, occupiedPct float64) {
	room, ok := rs.rooms.get(roomID)

	if !ok {
		return false, 0
	}

	room.mu.Lock()
	defer room.mu.Unlock()

	if len(room.points) == 0 {
		return false, 0
	}

	return room.points[len(room.points)-1].inRoom, room.occupiedPctLocked(windowSeconds, now)
}

// occupiedPctLocked integrates the presence timeline over the window ending at
// now. The caller must hold room.mu.
func (room *roomState) occupiedPctLocked(windowSeconds int, now time.Time) float64 {
	windowStart := now.Add(-time.Duration(windowSeconds) * time.Second)
	idx := sort.Search(len(room.points), func(i int) bool { return room.points[i].ts.After(windowStart) })

	// State prevailing at window start: the last point at/before windowStart,
	// or false (unknown) if the whole window predates our history.
	state := false
	if idx > 0 {
		state = room.points[idx-1].inRoom
	}

	occupiedSeconds := 0.0
	cursor := windowStart

	for i := idx; i < len(room.points); i++ {
		point := room.points[i]

		pointTS := point.ts
		if pointTS.After(now) {
			pointTS = now // clamp future-ts points (clock skew) to now
		}

		if pointTS.After(cursor) {
			if state {
				occupiedSeconds += pointTS.Sub(cursor).Seconds()
			}

			cursor = pointTS
		}

		state = point.inRoom
	}

	if now.After(cursor) && state {
		occupiedSeconds += now.Sub(cursor).Seconds()
	}

	pct := occupiedSeconds / float64(windowSeconds)
	if pct > 1.0 {
		pct = 1.0
	}

	if pct < 0 {
		pct = 0
	}

	return pct
}
