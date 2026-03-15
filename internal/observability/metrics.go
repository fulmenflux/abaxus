// Package observability holds Prometheus metric collectors.
package observability

import "github.com/prometheus/client_golang/prometheus"

// Metrics holds all Prometheus collectors for the billing platform.
type Metrics struct {
	EventsIngested *prometheus.CounterVec
	EventsDeduped  prometheus.Counter
	CalcDuration   prometheus.Histogram
	QueueDepth     prometheus.Gauge
	APIDuration    *prometheus.HistogramVec
}

// NewMetrics registers and returns all Prometheus collectors.
func NewMetrics() *Metrics {
	m := &Metrics{
		EventsIngested: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "billing_events_ingested_total",
			Help: "Total events ingested",
		}, []string{"metric_key", "status"}),
		EventsDeduped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "billing_events_deduped_total",
			Help: "Total duplicate events detected",
		}),
		CalcDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "billing_calculation_duration_seconds",
			Help:    "Duration of pricing calculations",
			Buckets: prometheus.DefBuckets,
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "billing_queue_depth",
			Help: "Current event queue depth",
		}),
		APIDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "billing_api_request_duration_seconds",
			Help:    "API request duration",
			Buckets: prometheus.DefBuckets,
		}, []string{"endpoint", "method", "status"}),
	}
	prometheus.MustRegister(
		m.EventsIngested, m.EventsDeduped,
		m.CalcDuration, m.QueueDepth, m.APIDuration,
	)
	return m
}
