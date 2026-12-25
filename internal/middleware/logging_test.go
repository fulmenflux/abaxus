package middleware

import (
	"fmt"
	"net/http/httptest"
	"sort"
	"testing"

	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The request metric has one series per route and status, however many
// distinct paths are requested.
func TestLoggingLabelsByRoute(t *testing.T) {
	vec := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "test_api_duration"}, []string{"endpoint", "method", "status"})
	reg := prometheus.NewRegistry()
	reg.MustRegister(vec)
	m := &Middleware{log: zerolog.Nop(), metrics: &observability.Metrics{APIDuration: vec}}

	app := fiber.New()
	app.Use(m.Logging)
	v1 := app.Group("/v1")
	v1.Get("/customers/:id", func(c *fiber.Ctx) error { return c.SendString("ok") })
	v1.Get("/missing/:id", func(c *fiber.Ctx) error { return fiber.ErrNotFound })
	v1.Get("/boom", func(c *fiber.Ctx) error { return fmt.Errorf("boom") })

	get := func(path string) int {
		resp, err := app.Test(httptest.NewRequest("GET", path, nil))
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	for i := 0; i < 1000; i++ {
		require.Equal(t, 404, get(fmt.Sprintf("/scan/%d/wp-admin.php", i)))
		require.Equal(t, 200, get(fmt.Sprintf("/v1/customers/cus_%d", i)))
	}
	require.Equal(t, 404, get("/v1/missing/x"))
	require.Equal(t, 500, get("/v1/boom"))

	mfs, err := reg.Gather()
	require.NoError(t, err)
	var series []string
	for _, mf := range mfs {
		for _, met := range mf.GetMetric() {
			l := map[string]string{}
			for _, p := range met.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			series = append(series, fmt.Sprintf("%s %s %s %d", l["endpoint"], l["method"], l["status"], met.GetHistogram().GetSampleCount()))
		}
	}
	sort.Strings(series)
	require.Equal(t, []string{
		"/v1/boom GET 500 1",
		"/v1/customers/:id GET 200 1000",
		"/v1/missing/:id GET 404 1",
		"unmatched GET 404 1000",
	}, series)
}
