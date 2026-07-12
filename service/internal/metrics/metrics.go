// Package metrics exposes the service's Prometheus metrics over a private
// registry, so tests can build isolated instances without touching the global default.
package metrics

import (
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds every collector the service exports.
type Metrics struct {
	registry *prometheus.Registry

	ingested       *prometheus.CounterVec
	rejected       *prometheus.CounterVec
	alarmsTotal    prometheus.Counter
	alarmsDeduped  prometheus.Counter
	sseSubscribers prometheus.Gauge
	alarmLatency   prometheus.Histogram

	// Pull-based (GaugeFunc): their sources (engine, WAL) are constructed after
	// Metrics, so the funcs are stored atomically since a scrape can race startup.
	queueDepthFn atomic.Pointer[func() int64]
	walSegmentFn atomic.Pointer[func() int64]
}

// The known label values, pre-created so they always appear in a scrape.
var (
	eventTypes    = []string{"heartbeat", "presence", "motion", "sleep_state", "fall_warn", "net_status"}
	rejectReasons = []string{
		"malformed_json",
		"missing_field",
		"unknown_type",
		"invalid_ts",
		"ts_future",
		"ts_past",
		"invalid_type_field",
	}
)

// New builds the registry and registers every collector.
func New() *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry()}

	m.ingested = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "events_ingested_total",
		Help: "Accepted events by type.",
	}, []string{"type"})

	m.rejected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "events_rejected_total",
		Help: "Rejected events by reason.",
	}, []string{"reason"})

	m.alarmsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "alarms_total",
		Help: "Distinct fall alarms accepted.",
	})

	m.alarmsDeduped = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "alarms_deduped_total",
		Help: "Fall warnings recognized as duplicates.",
	})

	m.sseSubscribers = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "sse_subscribers",
		Help: "Currently connected /alarms/stream subscribers.",
	})

	// DefBuckets spans 5ms-10s, so the sub-1s p95 the alarm feed is held to is actually resolvable.
	m.alarmLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "alarm_emit_latency_seconds",
		Help:    "Ingest to broadcast latency for alarms.",
		Buckets: prometheus.DefBuckets,
	})

	m.registry.MustRegister(
		m.ingested,
		m.rejected,
		m.alarmsTotal,
		m.alarmsDeduped,
		m.sseSubscribers,
		m.alarmLatency,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "ingest_queue_depth",
			Help: "Events accepted by ingest but not yet applied to aggregation state.",
		}, m.queueDepth),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "wal_segment_count",
			Help: "Number of WAL segment files on disk.",
		}, m.walSegments),
	)

	// A CounterVec only emits a series once its label is used; pre-create every
	// label here so an unused one reads 0 rather than being absent from the scrape.
	for _, eventType := range eventTypes {
		m.ingested.WithLabelValues(eventType)
	}

	for _, reason := range rejectReasons {
		m.rejected.WithLabelValues(reason)
	}

	return m
}

// Handler serves the metrics in Prometheus text exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) SetQueueDepthFunc(fn func() int64) { m.queueDepthFn.Store(&fn) }
func (m *Metrics) SetWALSegmentFunc(fn func() int64) { m.walSegmentFn.Store(&fn) }

// queueDepth and walSegments read 0 until wired up, which is correct during startup before any shards exist.
func (m *Metrics) queueDepth() float64 { return callGauge(&m.queueDepthFn) }

func (m *Metrics) walSegments() float64 { return callGauge(&m.walSegmentFn) }

func callGauge(holder *atomic.Pointer[func() int64]) float64 {
	fn := holder.Load()
	if fn == nil {
		return 0
	}

	return float64((*fn)())
}

func (m *Metrics) IncIngested(eventType string) { m.ingested.WithLabelValues(eventType).Inc() }
func (m *Metrics) IncRejected(reason string)    { m.rejected.WithLabelValues(reason).Inc() }
func (m *Metrics) IncAlarms()                   { m.alarmsTotal.Inc() }
func (m *Metrics) IncAlarmsDeduped()            { m.alarmsDeduped.Inc() }

func (m *Metrics) SSESubscriberDelta(delta int64) { m.sseSubscribers.Add(float64(delta)) }

// ObserveAlarmLatency records an ingest->broadcast duration in seconds.
func (m *Metrics) ObserveAlarmLatency(seconds float64) { m.alarmLatency.Observe(seconds) }
