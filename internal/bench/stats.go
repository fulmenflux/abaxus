// Package bench is the load generator and correctness verifier behind
// cmd/abaxus-bench. It measures what matters for a billing engine: ack
// throughput and latency, end-to-end freshness (event accepted -> visible in
// aggregates), and correctness under duplicates (events counted exactly once).
package bench

import (
	"sort"
	"time"
)

// Latency summarises a set of request durations.
type Latency struct {
	Count int           `json:"count"`
	Min   time.Duration `json:"min_ns"`
	P50   time.Duration `json:"p50_ns"`
	P95   time.Duration `json:"p95_ns"`
	P99   time.Duration `json:"p99_ns"`
	Max   time.Duration `json:"max_ns"`
}

// Summarise computes percentiles. The input slice is sorted in place.
func Summarise(d []time.Duration) Latency {
	if len(d) == 0 {
		return Latency{}
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	at := func(p float64) time.Duration {
		idx := int(float64(len(d)-1) * p)
		return d[idx]
	}
	return Latency{Count: len(d), Min: d[0], P50: at(0.50), P95: at(0.95), P99: at(0.99), Max: d[len(d)-1]}
}
