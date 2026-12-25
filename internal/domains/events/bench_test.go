package events

// Benchmarks of the hot ingest path. They are the micro measurements of the
// performance steps (knowledge/performance/02.action-plan.md): run with
// go test -run '^$' -bench . -benchmem -count 10 and compare with benchstat.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/shopspring/decimal"
)

func sampleInput(i int) domain.EventInput {
	return domain.EventInput{
		ID: fmt.Sprintf("evt-%d", i), Source: "svc", Type: "api_calls", Subject: "cust-7",
		Time: "2026-12-20T10:00:00Z",
		Data: domain.EventData{SubscriptionID: "sub_1", Value: decimal.NewFromInt(3),
			Properties: json.RawMessage(`{"region":"eu","model":"x","user_id":"u1"}`)},
	}
}

func BenchmarkValidateInput(b *testing.B) {
	in := sampleInput(1)
	now := time.Now().UTC()
	ids := idgen.AcquireSeq() // the seq is assigned next to validation, as in ingestMany
	defer ids.Release()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e, _ := validateInput(in, "proj_1", now)
		e.Seq = ids.Next()
		_ = e
	}
}

func BenchmarkPayloadHash(b *testing.B) {
	in := sampleInput(1)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = payloadHash(in)
	}
}

func BenchmarkCanonicalJSON(b *testing.B) {
	raw := sampleInput(1).Data.Properties
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = canonicalJSON(raw)
	}
}

func BenchmarkIngestManyValidate1000(b *testing.B) {
	ins := make([]domain.EventInput, 1000)
	for i := range ins {
		ins[i] = sampleInput(i)
	}
	now := time.Now().UTC()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		// As ingestMany does: one presized slice, events validated into it,
		// seq from one Seq per batch.
		evts := make([]domain.Event, 0, len(ins))
		ids := idgen.AcquireSeq()
		for _, in := range ins {
			e, _ := validateInput(in, "proj_1", now)
			e.Seq = ids.Next()
			evts = append(evts, e)
		}
		ids.Release()
		_ = evts
	}
}

func BenchmarkDecodeBatch1000(b *testing.B) {
	ins := make([]domain.EventInput, 1000)
	for i := range ins {
		ins[i] = sampleInput(i)
	}
	body, _ := json.Marshal(domain.BatchEventInput{Events: ins})
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var batch domain.BatchEventInput
		_ = json.Unmarshal(body, &batch)
	}
}

func BenchmarkEncodeBatchResponse1000(b *testing.B) {
	rs := make([]domain.BatchItemResult, 1000)
	for i := range rs {
		rs[i] = domain.BatchItemResult{Index: i, Status: 202, EventID: fmt.Sprintf("evt-%d", i)}
	}
	resp := domain.BatchResponse{Results: rs}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = json.Marshal(resp)
	}
}

func BenchmarkLogSinkSubmit1000(b *testing.B) {
	ins := make([]domain.EventInput, 1000)
	for i := range ins {
		ins[i] = sampleInput(i)
	}
	now := time.Now().UTC()
	evts := make([]domain.Event, 0, 1000)
	for _, in := range ins {
		e, _ := validateInput(in, "proj_1", now)
		evts = append(evts, e)
	}
	l := newLogSink(nopPub{})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range evts {
			evts[j].ID = fmt.Sprintf("e-%d-%d", i, j) // fresh identities each round
		}
		_, _ = l.submit(context.Background(), evts)
	}
}

type nopPub struct{}

func (nopPub) Publish(_ context.Context, _ []domain.Event) error { return nil }

// BenchmarkCapAdmitHit is the per-event cap check with the cap cached, from
// many goroutines: one lock acquisition per event since step 8.
func BenchmarkCapAdmitHit(b *testing.B) {
	c := newCapCache(time.Hour, time.Now, func(context.Context, string, string, string, time.Time) (CapState, bool, error) {
		return CapState{Limit: decimal.NewFromInt(1 << 62), Aggregation: "sum"}, true, nil
	})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		e := domain.Event{ProjectID: "p", Subject: "c", Type: "m", Data: domain.EventData{Value: decimal.NewFromInt(1)}}
		for pb.Next() {
			_, _, _ = c.admit(context.Background(), &e)
		}
	})
}
