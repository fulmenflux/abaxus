package pgdb

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// StatsCollector exports pgxpool statistics as Prometheus metrics, so a pool
// that is too small for its flushers, workers and request reads shows up as
// waiting acquires instead of unexplained latency (audit D-05).
type StatsCollector struct {
	pool *pgxpool.Pool

	acquires, emptyAcquires, canceledAcquires, acquireSeconds *prometheus.Desc
	acquired, idle, constructing, total, max                  *prometheus.Desc
}

// NewStatsCollector returns a collector for pool. Register it once.
func NewStatsCollector(pool *pgxpool.Pool) *StatsCollector {
	d := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc("billing_db_pool_"+name, help, nil, nil)
	}
	return &StatsCollector{
		pool:             pool,
		acquires:         d("acquires_total", "Connections acquired from the pool."),
		emptyAcquires:    d("empty_acquires_total", "Acquires that had to wait because no idle connection was available."),
		canceledAcquires: d("canceled_acquires_total", "Acquires canceled by their context while waiting."),
		acquireSeconds:   d("acquire_seconds_total", "Total time spent acquiring connections."),
		acquired:         d("acquired_connections", "Connections currently in use."),
		idle:             d("idle_connections", "Idle connections in the pool."),
		constructing:     d("constructing_connections", "Connections being opened."),
		total:            d("total_connections", "Open connections in the pool."),
		max:              d("max_connections", "Configured pool size (database.max_conns)."),
	}
}

// Describe implements prometheus.Collector.
func (c *StatsCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.acquires, c.emptyAcquires, c.canceledAcquires, c.acquireSeconds,
		c.acquired, c.idle, c.constructing, c.total, c.max} {
		ch <- d
	}
}

// Collect implements prometheus.Collector. pool.Stat is cheap: it reads
// counters under the pool's own lock.
func (c *StatsCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	counter := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	gauge := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v)
	}
	counter(c.acquires, float64(s.AcquireCount()))
	counter(c.emptyAcquires, float64(s.EmptyAcquireCount()))
	counter(c.canceledAcquires, float64(s.CanceledAcquireCount()))
	counter(c.acquireSeconds, s.AcquireDuration().Seconds())
	gauge(c.acquired, float64(s.AcquiredConns()))
	gauge(c.idle, float64(s.IdleConns()))
	gauge(c.constructing, float64(s.ConstructingConns()))
	gauge(c.total, float64(s.TotalConns()))
	gauge(c.max, float64(s.MaxConns()))
}
