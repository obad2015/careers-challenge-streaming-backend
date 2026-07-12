package engine

import (
	"encoding/json"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/appendlog"
)

// Alarm is the persisted, API-facing representation of a distinct
// (deduplicated) fall_warn.
type Alarm struct {
	ID         uint64  `json:"id"`
	EventID    string  `json:"event_id"`
	DeviceID   string  `json:"device_id"`
	RoomID     string  `json:"room_id"`
	TS         string  `json:"ts"`
	Confidence float64 `json:"confidence"`
	IngestedAt float64 `json:"ingested_at"`
}

// eventKey is the dedup identity of a fall: one device, one device-ts. It is
// a comparable struct so it can be used as a map key directly.
type eventKey struct {
	deviceID string
	ts       string
}

// AlarmStore holds alarm history, fall-dedup state, the SSE subscriber set, and
// the alarm log behind one mutex, so snapshot+subscribe is atomic and the log is
// written in id order.
type AlarmStore struct {
	mu     sync.Mutex
	nextID uint64
	alarms []Alarm               // should fit in memory
	seen   map[eventKey]struct{} // for dedup + replay idempotence

	subs      map[uint64]chan Alarm
	nextSubID uint64

	log *appendlog.File
}

const (
	// alarmLogFlushInterval is the group-commit tick: writes are flushed and
	// fsynced on this interval by a background goroutine, never synchronously.
	alarmLogFlushInterval = 100 * time.Millisecond

	// nanosPerSecond converts a UnixNano reading to the float seconds used on
	// the wire (Alarm.IngestedAt) and the ?since= query param.
	nanosPerSecond = 1e9
)

func NewAlarmStore() *AlarmStore {
	return &AlarmStore{
		// IDs start at 1: SSE resume treats "no Last-Event-ID" the same as "0".
		nextID: 1,
		seen:   make(map[eventKey]struct{}),
		subs:   make(map[uint64]chan Alarm),
	}
}

// OpenLog opens (creating if needed) the append-only alarm log used as both
// durable storage and the dedup source of truth, and starts its group-commit
// loop. It is the same append-only log the WAL is built from; only the retention
// policy differs -- alarms are never pruned, because /alarms must serve the full
// history with stable ids for SSE resume.
func (as *AlarmStore) OpenLog(path string) error {
	log, err := appendlog.Open(path, appendlog.Options{
		Name:          "alarm log",
		FlushInterval: alarmLogFlushInterval,
	})
	if err != nil {
		return err
	}

	as.log = log

	return nil
}

func (as *AlarmStore) Close() error {
	if as.log == nil {
		return nil
	}

	return as.log.Close()
}

// LoadLog rebuilds in-memory alarm/dedup state from an existing alarms.jsonl.
// Tolerates a corrupt or truncated final line.
func (as *AlarmStore) LoadLog(reader io.Reader) (int, error) {
	var maxID uint64

	loaded, err := appendlog.ScanReader(reader, func(line []byte) error {
		var alarm Alarm
		if err := json.Unmarshal(line, &alarm); err != nil {
			return err
		}

		as.alarms = append(as.alarms, alarm)
		as.seen[eventKey{deviceID: alarm.DeviceID, ts: alarm.TS}] = struct{}{}

		if alarm.ID > maxID {
			maxID = alarm.ID
		}

		return nil
	})
	if err != nil {
		return loaded, err
	}

	if len(as.alarms) > 0 {
		as.nextID = maxID + 1
	}

	// TryAccept writes the log under mu, so a file this build produced is already
	// id-ordered. Sort anyway: Since and Subscribe both binary-search as.alarms,
	// so a hand-edited or older-build file that is out of order would not fail
	// loudly here -- it would silently return the wrong alarms.
	sort.Slice(as.alarms, func(i, j int) bool { return as.alarms[i].ID < as.alarms[j].ID })

	return loaded, nil
}

// TryAccept dedups a fall and, if distinct, assigns an id, records it, and
// broadcasts it to SSE subscribers; ok is false for duplicates and replays.
func (as *AlarmStore) TryAccept(event Event) (alarm Alarm, ok bool) {
	// Dedup is exact device_id+ts, not distance-based: two real falls from one
	// device always differ in ts, while a distance rule would false-merge them.
	key := eventKey{deviceID: event.DeviceID, ts: event.TS}

	as.mu.Lock()
	defer as.mu.Unlock()

	if _, exists := as.seen[key]; exists {
		return Alarm{}, false
	}

	as.seen[key] = struct{}{}

	confidence := 0.0
	if event.Confidence != nil {
		confidence = *event.Confidence
	}

	id := as.nextID
	as.nextID++
	alarm = Alarm{
		ID:         id,
		EventID:    event.DeviceID + ":" + event.TS,
		DeviceID:   event.DeviceID,
		RoomID:     event.RoomID,
		TS:         event.TS,
		Confidence: confidence,
		// IngestedAt is wall-clock now, used only for the latency metric.
		IngestedAt: float64(time.Now().UnixNano()) / nanosPerSecond,
	}

	as.alarms = append(as.alarms, alarm)

	// Under mu on purpose, so alarms.jsonl comes out id-ordered by construction.
	// It costs nothing: this is a marshal and a memcpy into a 1MB buffer, and the
	// fsync happens off this path on the group-commit tick.
	as.appendToLog(alarm)

	for subID, ch := range as.subs {
		select {
		case ch <- alarm:
		default:
			// Slow subscriber: drop its connection, never the alarm.
			close(ch)
			delete(as.subs, subID)
		}
	}

	return alarm, true
}

// appendToLog buffers one alarm into the alarm log. Callers hold as.mu.
func (as *AlarmStore) appendToLog(alarm Alarm) {
	if as.log == nil {
		return
	}

	line, err := json.Marshal(alarm)
	if err != nil {
		slog.Warn("failed to marshal alarm for log", "error", err, "event_id", alarm.EventID)
		return
	}

	if err := as.log.Append(line); err != nil {
		slog.Warn("failed to append alarm to log", "error", err, "event_id", alarm.EventID)
	}
}

// Since returns alarms with IngestedAt strictly greater than sinceTime,
// ordered by id. A zero sinceTime returns everything.
func (as *AlarmStore) Since(sinceTime time.Time) []Alarm {
	as.mu.Lock()
	defer as.mu.Unlock()

	if sinceTime.IsZero() {
		out := make([]Alarm, len(as.alarms))
		copy(out, as.alarms)

		return out
	}

	sinceSec := float64(sinceTime.UnixNano()) / nanosPerSecond
	idx := sort.Search(len(as.alarms), func(i int) bool { return as.alarms[i].IngestedAt > sinceSec })
	out := make([]Alarm, len(as.alarms)-idx)
	copy(out, as.alarms[idx:])

	return out
}

// Subscribe registers a new SSE subscriber and atomically returns a snapshot
// of alarms with id > sinceID, so live reads can follow it with no gap.
func (as *AlarmStore) Subscribe(sinceID uint64, bufSize int) (subID uint64, ch chan Alarm, snapshot []Alarm) {
	as.mu.Lock()
	defer as.mu.Unlock()

	ch = make(chan Alarm, bufSize)
	subID = as.nextSubID
	as.nextSubID++
	as.subs[subID] = ch

	idx := sort.Search(len(as.alarms), func(i int) bool { return as.alarms[i].ID > sinceID })
	snapshot = make([]Alarm, len(as.alarms)-idx)
	copy(snapshot, as.alarms[idx:])

	return subID, ch, snapshot
}

func (as *AlarmStore) Unsubscribe(subID uint64) {
	as.mu.Lock()
	defer as.mu.Unlock()
	delete(as.subs, subID) // no-op if already removed by an overflow drop
}
