package engine

import (
	"log/slog"
	"time"

	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/metrics"
)

// Engine applies accepted events to the in-memory aggregation state. Apply runs
// inline on the ingest goroutine; it is commutative and ts-keyed, so concurrent
// handlers applying out of order still land on the same state.
type Engine struct {
	Devices *DeviceStore
	Rooms   *RoomStore
	Alarms  *AlarmStore
	Metrics *metrics.Metrics

	// q is nil unless StartQueue is called. Benchmark scaffolding only; see
	// queue_bench.go.
	q *queueMode
}

func New(m *metrics.Metrics) *Engine {
	return &Engine{
		Devices: NewDeviceStore(),
		Rooms:   NewRoomStore(),
		Alarms:  NewAlarmStore(),
		Metrics: m,
	}
}

// Apply mutates in-memory state for one accepted event, arriving live.
func (e *Engine) Apply(event Event, now time.Time) {
	e.apply(event, now, true)
}

// Replay applies a WAL-recovered event: Apply without the metrics. Alarms load
// before the WAL replays, so every retained fall misses dedup on the way back
// in -- counting those would report phantom duplicates on every boot.
func (e *Engine) Replay(event Event, now time.Time) {
	e.apply(event, now, false)
}

// apply is the single path for live ingest and replay, so recovery cannot
// diverge from ingest. live gates the metrics only, never the state.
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
