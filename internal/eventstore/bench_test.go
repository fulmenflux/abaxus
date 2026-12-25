package eventstore

// Benchmarks of the hot ingest path. They are the micro measurements of the
// performance steps (knowledge/performance/02.action-plan.md): run with
// go test -run '^$' -bench . -benchmem -count 10 and compare with benchstat.

import (
	"fmt"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

func mk(n int) []domain.Event {
	out := make([]domain.Event, n)
	for i := range out {
		out[i] = domain.Event{Seq: "01HZ0000000000000000000000", ID: fmt.Sprintf("evt-%d", i), Source: "svc", SpecVersion: "1.0",
			Type: "api_calls", Subject: "cust-7", Time: time.Now().UTC(), ReceivedAt: time.Now().UTC(), ProjectID: "proj_1",
			Data:        domain.EventData{SubscriptionID: "sub_1", Value: decimal.NewFromFloat(3.25), Properties: []byte(`{"region":"eu"}`)},
			PayloadHash: "0123456789abcdef0123456789abcdef"}
	}
	return out
}

// the argument building of writeBatch step 1 + insertEvents, without the SQL
func BenchmarkArgBuild1000(b *testing.B) {
	evts := mk(1000)
	b.ReportAllocs()
	for k := 0; k < b.N; k++ {
		n := len(evts)
		projects := make([]string, n)
		hashes := make([][]byte, n)
		eventIDs := make([]string, n)
		payloadHashes := make([][]byte, n)
		times := make([]time.Time, n)
		for i, e := range evts {
			projects[i], hashes[i], eventIDs[i] = e.ProjectID, keyBytes(e.Source, e.ID), e.ID
			payloadHashes[i], times[i] = hashBytes(e.PayloadHash), e.Time
		}
		claimed := make(map[string]bool, n)
		for i := range hashes {
			claimed[projects[i]+"\x00"+string(hashes[i])] = true
		}
		var fresh []domain.Event
		won := make(map[string]bool, len(claimed))
		for i, e := range evts {
			kk := e.ProjectID + "\x00" + string(hashes[i])
			if claimed[kk] && !won[kk] {
				won[kk] = true
				fresh = append(fresh, e)
			}
		}
		seq := make([]string, n)
		value := make([]string, n)
		props := make([]string, n)
		period := make([]time.Time, n)
		for i, e := range fresh {
			seq[i] = e.Seq
			value[i] = e.Data.Value.String()
			props[i] = string(e.Data.Properties)
			period[i] = PeriodStart(e)
		}
	}
}

// keySink keeps the results alive, as writeBatch does by storing them in the
// statement arguments; a discarded result lets the compiler keep everything on
// the stack and hides the allocation real callers pay.
var keySink [][]byte

func BenchmarkKeyBytes(b *testing.B) {
	keySink = make([][]byte, 1024)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		keySink[i&1023] = keyBytes("svc", "evt-12345")
	}
}

func BenchmarkDecimalString(b *testing.B) {
	d := decimal.NewFromFloat(3.25)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = d.String()
	}
}
