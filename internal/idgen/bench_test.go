package idgen

// Benchmarks of the hot ingest path. They are the micro measurements of the
// performance steps (knowledge/performance/02.action-plan.md): run with
// go test -run '^$' -bench . -benchmem -count 10 and compare with benchstat.

import "testing"

func BenchmarkNewULID(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = NewULID()
	}
}
func BenchmarkNewULIDParallel(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = NewULID()
		}
	})
}
func BenchmarkHashKey(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = HashKey("some-api-key-token-xxxxxxxxxxxxxxxxxxxxxxxx")
	}
}

func BenchmarkSeqNext(b *testing.B) {
	s := AcquireSeq()
	defer s.Release()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = s.Next()
	}
}
