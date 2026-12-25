package apperr

// Micro benchmarks of the ingest decode (knowledge/performance, step 5).

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

func batchBody() []byte {
	ins := make([]domain.EventInput, 1000)
	for i := range ins {
		ins[i] = domain.EventInput{
			ID: fmt.Sprintf("evt-%d", i), Source: "svc", Type: "api_calls", Subject: "cust-7",
			Time: "2026-12-20T10:00:00Z",
			Data: domain.EventData{SubscriptionID: "sub_1", Value: decimal.NewFromInt(3),
				Properties: json.RawMessage(`{"region":"eu","model":"x","user_id":"u1"}`)},
		}
	}
	b, _ := json.Marshal(domain.BatchEventInput{Events: ins})
	return b
}

func benchDecode(b *testing.B, decode func([]byte, any) error) {
	body := batchBody()
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var batch domain.BatchEventInput
		if err := decode(body, &batch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeBatch1000Std(b *testing.B)  { benchDecode(b, json.Unmarshal) }
func BenchmarkDecodeBatch1000Fast(b *testing.B) { benchDecode(b, decodeFast) }
