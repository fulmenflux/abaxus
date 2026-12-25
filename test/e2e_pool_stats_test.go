package test

import (
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/prometheus/client_golang/prometheus"
)

// The pool statistics are exported with the configured size and counters that
// move when connections are used.
func (s *E2ESuite) TestPoolStatsCollector() {
	reg := prometheus.NewRegistry()
	s.Require().NoError(reg.Register(pgdb.NewStatsCollector(s.db)))

	values := func() map[string]float64 {
		mfs, err := reg.Gather()
		s.Require().NoError(err)
		out := map[string]float64{}
		for _, mf := range mfs {
			m := mf.GetMetric()[0]
			if c := m.GetCounter(); c != nil {
				out[mf.GetName()] = c.GetValue()
			} else {
				out[mf.GetName()] = m.GetGauge().GetValue()
			}
		}
		return out
	}
	before := values()
	s.Len(before, 9)
	s.Equal(5.0, before["billing_db_pool_max_connections"], "the suite's pool size")

	var one int
	s.Require().NoError(s.db.QueryRow(s.ctx, `SELECT 1`).Scan(&one))
	after := values()
	s.Greater(after["billing_db_pool_acquires_total"], before["billing_db_pool_acquires_total"])
	s.GreaterOrEqual(after["billing_db_pool_total_connections"], 1.0)
}
