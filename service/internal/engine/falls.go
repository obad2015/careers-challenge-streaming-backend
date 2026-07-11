package engine

import (
	"bufio"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"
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

// AlarmStore holds alarm history, fall-dedup state, and SSE subscribers
// behind one mutex, so snapshot+subscribe is atomic; log writes use logMu.
type AlarmStore struct {
	mu     sync.Mutex
	nextID uint64
	alarms []Alarm               // should fit in memory
	seen   map[eventKey]struct{} // for dedup + replay idempotence

	subs      map[uint64]chan Alarm
	nextSubID uint64

	logPath   string
	logFile   *os.File
	logMu     sync.Mutex
	logWriter *bufio.Writer
	flushStop chan struct{}
	flushDone chan struct{}
}

const (
	// alarmLogFlushInterval is the group-commit tick: writes are flushed and
	// fsynced on this interval by a background goroutine, never synchronously.
	alarmLogFlushInterval = 100 * time.Millisecond

	alarmLogFilePerm = 0o644

	// alarmLogWriterBuffer batches log writes into megabyte-sized syscalls.
	alarmLogWriterBuffer = 1 << 20

	// Scanner limits for reading alarms.jsonl back at boot.
	loadScannerInitial = 64 * 1024
	loadScannerMax     = 1024 * 1024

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
// durable storage and the dedup source of truth, and starts its flush loop.
func (as *AlarmStore) OpenLog(path string) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, alarmLogFilePerm)
	if err != nil {
		return err
	}

	as.logPath = path
	as.logFile = file
	as.logWriter = bufio.NewWriterSize(file, alarmLogWriterBuffer)
	as.flushStop = make(chan struct{})
	as.flushDone = make(chan struct{})

	go as.flushLoop()

	return nil
}

// flushLoop group-commits the alarm log on a ticker, not per-alarm, so a
// slow disk never sits on the ingest -> broadcast latency path.
func (as *AlarmStore) flushLoop() {
	ticker := time.NewTicker(alarmLogFlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			as.flushAndSync()
		case <-as.flushStop:
			as.flushAndSync()
			close(as.flushDone)

			return
		}
	}
}

// flushAndSync logs failures rather than swallowing them: a silent write
// failure here would re-emit a fall as a new alarm on the next restart.
func (as *AlarmStore) flushAndSync() {
	as.logMu.Lock()
	defer as.logMu.Unlock()

	if err := as.logWriter.Flush(); err != nil {
		slog.Error("alarm log: flush failed, buffered alarms are not durable", "error", err)
		return
	}

	if err := as.logFile.Sync(); err != nil {
		slog.Error("alarm log: fsync failed, buffered alarms are not durable", "error", err)
	}
}

func (as *AlarmStore) Close() error {
	if as.flushStop != nil {
		close(as.flushStop)
		<-as.flushDone
	}

	if as.logFile != nil {
		return as.logFile.Close()
	}

	return nil
}

// LoadLog rebuilds in-memory alarm/dedup state from an existing alarms.jsonl.
// Tolerates a truncated final line.
func (as *AlarmStore) LoadLog(reader io.Reader) (int, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, loadScannerInitial), loadScannerMax)

	loaded := 0
	var maxID uint64

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var alarm Alarm
		if err := json.Unmarshal(line, &alarm); err != nil {
			slog.Warn("skipping corrupt alarm log line", "error", err)
			continue
		}

		as.alarms = append(as.alarms, alarm)
		as.seen[eventKey{deviceID: alarm.DeviceID, ts: alarm.TS}] = struct{}{}

		if alarm.ID > maxID {
			maxID = alarm.ID
		}

		loaded++
	}

	if len(as.alarms) > 0 {
		as.nextID = maxID + 1
	}

	// Falls can hit alarms.jsonl out of ID order (TryAccept releases mu before
	// the log write), so re-sort by ID rather than trusting file order.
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

	if _, exists := as.seen[key]; exists {
		as.mu.Unlock()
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

	for subID, ch := range as.subs {
		select {
		case ch <- alarm:
		default:
			// Slow subscriber: drop its connection, never the alarm.
			close(ch)
			delete(as.subs, subID)
		}
	}

	// log has its own lock
	as.mu.Unlock()

	as.appendToLog(alarm)

	return alarm, true
}

func (as *AlarmStore) appendToLog(alarm Alarm) {
	if as.logWriter == nil {
		return
	}

	line, err := json.Marshal(alarm)
	if err != nil {
		slog.Warn("failed to marshal alarm for log", "error", err, "event_id", alarm.EventID)
		return
	}

	line = append(line, '\n')

	as.logMu.Lock()
	defer as.logMu.Unlock()

	if _, err := as.logWriter.Write(line); err != nil {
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
