package test

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// TestKafkaIngestRate measures how fast the Kafka ingest subscriber stores
// events end to end (consume, ingest, queue, aggregate worker). It is a
// measurement, not a check, and runs only when KAFKA_RATE_EVENTS is set:
//
//	KAFKA_RATE_EVENTS=5000 go test ./test -run 'TestKafkaIngest/TestKafkaIngestRate' -v
func (s *KafkaIngestSuite) TestKafkaIngestRate() {
	n, _ := strconv.Atoi(os.Getenv("KAFKA_RATE_EVENTS"))
	if n <= 0 {
		s.T().Skip("set KAFKA_RATE_EVENTS to measure the Kafka ingest rate")
	}
	customerID := uniqueCustomer("rate")
	evts := make([]domain.EventInput, n)
	for i := range evts {
		evts[i] = eventInput(customerID, "api_calls", fmt.Sprintf("rate-%s-%d", customerID, i), 1)
	}
	start := time.Now() // publishing overlaps with consuming, so it is inside the measure
	for i := 0; i < n; i += 1000 {
		s.publish(evts[i:min(i+1000, n)]...)
	}
	s.waitForEvents(customerID, n)
	d := time.Since(start)
	s.T().Logf("kafka ingest rate: %d events published and stored in %s, %.0f events/s", n, d.Round(time.Millisecond), float64(n)/d.Seconds())
}
