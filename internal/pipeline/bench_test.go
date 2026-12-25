package pipeline

// Benchmarks of the hot ingest path. They are the micro measurements of the
// performance steps (knowledge/performance/02.action-plan.md): run with
// go test -run '^$' -bench . -benchmem -count 10 and compare with benchstat.

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
)

func benchEvent(i int) domain.Event {
	return domain.Event{Seq: "01HZ0000000000000000000000", ID: fmt.Sprintf("evt-%d", i), Source: "svc", SpecVersion: "1.0",
		Type: "api_calls", Subject: "cust-7", Time: time.Now().UTC(), ReceivedAt: time.Now().UTC(), ProjectID: "proj_1",
		Data:        domain.EventData{SubscriptionID: "sub_1", Value: decimal.NewFromInt(3), Properties: json.RawMessage(`{"region":"eu","model":"x","user_id":"u1"}`)},
		PayloadHash: "0123456789abcdef0123456789abcdef"}
}

func BenchmarkRawMessage(b *testing.B) {
	e := benchEvent(1)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = RawMessage(&e, RecordFormatJSON)
	}
}

func BenchmarkRawMessageBinary(b *testing.B) {
	e := benchEvent(1)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = RawMessage(&e, RecordFormatBinary)
	}
}

func BenchmarkSinkDecodeEvent(b *testing.B) {
	e := benchEvent(1)
	v, _ := json.Marshal(e)
	b.SetBytes(int64(len(v)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var out domain.Event
		_ = json.Unmarshal(v, &out)
	}
}

func BenchmarkSinkDecodeBinary(b *testing.B) {
	e := benchEvent(1)
	v := AppendBinaryRecord(nil, &e)
	b.SetBytes(int64(len(v)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var out domain.Event
		_ = DecodeRecord(v, &out)
	}
}

func BenchmarkDecide1000(b *testing.B) {
	dir := b.TempDir()
	ks, err := OpenKeyStore(dir, 64)
	if err != nil {
		b.Fatal(err)
	}
	defer ks.Close()
	s := &Stage{store: ks, now: time.Now}
	batch := make([]kafka.Message, 1000)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		for i := range batch {
			e := benchEvent(n*1000 + i)
			m, _ := RawMessage(&e, RecordFormatJSON)
			m.Partition, m.Offset = 0, int64(i)
			batch[i] = m
		}
		b.StartTimer()
		_, _ = s.decide(batch)
	}
}

func BenchmarkKeyStoreApply1000(b *testing.B) {
	ks, err := OpenKeyStore(b.TempDir(), 64)
	if err != nil {
		b.Fatal(err)
	}
	defer ks.Close()
	keys := make([]CommitKey, 1000)
	b.ReportAllocs()
	for n := 0; n < b.N; n++ {
		for i := range keys {
			k := []byte(fmt.Sprintf("%016d", n*1000+i))
			keys[i] = CommitKey{Project: "proj_1", Key: k, Entry: Entry{PayloadHash: "0123456789abcdef0123456789abcdef", FirstSeen: 1}}
		}
		_ = ks.Apply(Commit{Topic: "t", Partition: 0, Next: int64(n), Keys: keys, NoSync: true})
	}
}
