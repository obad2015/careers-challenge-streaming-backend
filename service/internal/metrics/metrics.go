// Package metrics exposes the service's Prometheus metrics over a private
// registry, so tests can build isolated instances without touching the global default.
package metrics

import (
	"net/http"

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

// RegisterWALSegmentCount wires the wal_segment_count gauge to its source. It
// cannot live in New: the WAL only exists once recovery has replayed the old
// segments, which happens after the metrics are built.
func (m *Metrics) RegisterWALSegmentCount(fn func() int64) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "wal_segment_count",
		Help: "Number of WAL segment files on disk.",
	}, func() float64 { return float64(fn()) }))
}

func (m *Metrics) IncIngested(eventType string) { m.ingested.WithLabelValues(eventType).Inc() }
func (m *Metrics) IncRejected(reason string)    { m.rejected.WithLabelValues(reason).Inc() }
func (m *Metrics) IncAlarms()                   { m.alarmsTotal.Inc() }
func (m *Metrics) IncAlarmsDeduped()            { m.alarmsDeduped.Inc() }

func (m *Metrics) SSESubscriberDelta(delta int64) { m.sseSubscribers.Add(float64(delta)) }

// ObserveAlarmLatency records an ingest->broadcast duration in seconds.
func (m *Metrics) ObserveAlarmLatency(seconds float64) { m.alarmLatency.Observe(seconds) }
