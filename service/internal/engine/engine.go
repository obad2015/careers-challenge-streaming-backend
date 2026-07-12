package engine

import (
	"log/slog"
	"sync"
	"time"

	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/metrics"
)

// Engine applies accepted events to the in-memory aggregation state. Apply is
// commutative and ts-keyed, so apply order can never change the result.
type Engine struct {
	Devices *DeviceStore
	Rooms   *RoomStore
	Alarms  *AlarmStore
	Metrics *metrics.Metrics

	queue chan Event
	stop  chan struct{}
	wg    sync.WaitGroup
}

const (
	// queueCap is the backpressure buffer; full means the ingest handler blocks.
	queueCap = 64 * 1024

	numWorkers = 16
)

func New(m *metrics.Metrics) *Engine {
	return &Engine{
		Devices: NewDeviceStore(),
		Rooms:   NewRoomStore(),
		Alarms:  NewAlarmStore(),
		Metrics: m,
		queue:   make(chan Event, queueCap),
		stop:    make(chan struct{}),
	}
}

// Enqueue hands an event to the workers, blocking when the queue is full.
// fall_warn is applied inline so it never waits behind a heartbeat backlog.
func (e *Engine) Enqueue(event Event) {
	if event.Type == FallWarn {
		e.Apply(event, time.Now())

		return
	}

	e.queue <- event
}

// QueueDepth reports pending events, for the ingest_queue_depth gauge.
func (e *Engine) QueueDepth() int64 {
	return int64(len(e.queue))
}

// Start launches the worker pool.
func (e *Engine) Start() {
	for range numWorkers {
		e.wg.Add(1)

		go e.worker()
	}
}

// Stop drains what is already queued, then exits.
func (e *Engine) Stop() {
	close(e.stop)
	e.wg.Wait()
}

func (e *Engine) worker() {
	defer e.wg.Done()

	for {
		select {
		case event := <-e.queue:
			e.Apply(event, time.Now())
		case <-e.stop:
			for {
				select {
				case event := <-e.queue:
					e.Apply(event, time.Now())
				default:
					return
				}
			}
		}
	}
}

// Apply mutates in-memory state for one accepted event, arriving live.
func (e *Engine) Apply(event Event, now time.Time) {
	e.apply(event, now, true)
}

// Replay applies an event recovered from the WAL at boot. It is Apply without
// the metrics.
//
// The counters describe what this process ingested. A fall already recorded in
// alarms.jsonl is neither a new alarm nor a live duplicate -- and since the
// alarm log is loaded *before* the WAL is replayed, every retained fall would
// otherwise miss dedup and inflate alarms_deduped_total on every single boot,
// by up to a full retention window's worth of falls.
func (e *Engine) Replay(event Event, now time.Time) {
	e.apply(event, now, false)
}

// apply is the one path both live ingest and replay run through, so recovery
// can never diverge from what live ingest would have done. live gates only the
// metrics, never the state.
func (e *Engine) apply(event Event, now time.Time, live bool) {
	switch event.Type {
	case Heartbeat:
		e.Devices.ApplyHeartbeat(event.DeviceID, event, now)
	case Presence:
		if event.InRoom != nil {
			e.Rooms.ApplyPresence(event.RoomID, event.TSTime, *event.InRoom, now)
		}
	case FallWarn:
		e.applyFall(event, live)
	case Motion, SleepState, NetStatus:
		// Ingested, WAL'd and counted, but no aggregation is required for
		// these types beyond acceptance.
	default:
		slog.Warn("apply: unexpected event type", "type", event.Type)
	}
}

func (e *Engine) applyFall(event Event, live bool) {
	_, accepted := e.Alarms.TryAccept(event)

	if e.Metrics == nil || !live {
		return
	}

	if !accepted {
		e.Metrics.IncAlarmsDeduped()

		return
	}

	e.Metrics.IncAlarms()

	if !event.ReceivedAt.IsZero() {
		e.Metrics.ObserveAlarmLatency(time.Since(event.ReceivedAt).Seconds())
	}
}

// DeviceHealth returns (last_heartbeat_ts, availability_5m, found).
func (e *Engine) DeviceHealth(deviceID string, now time.Time) (string, float64, bool) {
	return e.Devices.Health(deviceID, now)
}
