package idgen

import (
	"sync"
	"testing"

	"github.com/oklog/ulid/v2"
)

// Thousands of ids per millisecond from one Seq: every one is greater than the
// one before, so the monotonic increment, not the clock, orders them.
func TestSeqStrictlyIncreases(t *testing.T) {
	s := AcquireSeq()
	defer s.Release()
	prev := s.Next()
	for i := 0; i < 200_000; i++ {
		id := s.Next()
		if id <= prev {
			t.Fatalf("id %d: %s is not after %s", i, id, prev)
		}
		if _, err := ulid.ParseStrict(id); err != nil {
			t.Fatalf("id %d: %q is not a ULID: %v", i, id, err)
		}
		prev = id
	}
}

// Many goroutines, each with its own Seq or calling NewULID: no id is given
// twice, and each Seq stays strictly increasing while the others run.
func TestIDsAreUniqueUnderConcurrency(t *testing.T) {
	const workers, each = 32, 5_000
	var (
		mu  sync.Mutex
		all = make(map[string]struct{}, 2*workers*each)
		wg  sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ids := make([]string, 0, 2*each)
			s := AcquireSeq()
			prev := ""
			for i := 0; i < each; i++ {
				id := s.Next()
				if id <= prev {
					t.Errorf("worker %d: %s is not after %s", w, id, prev)
					break
				}
				prev = id
				ids = append(ids, id, NewULID())
			}
			s.Release()
			mu.Lock()
			defer mu.Unlock()
			for _, id := range ids {
				if _, dup := all[id]; dup {
					t.Errorf("id %s given twice", id)
				}
				all[id] = struct{}{}
			}
		}(w)
	}
	wg.Wait()
	if len(all) != 2*workers*each {
		t.Fatalf("%d distinct ids, want %d", len(all), 2*workers*each)
	}
}

// Two sources seeded at the same time must not produce the same ids.
func TestSourcesAreSeededApart(t *testing.T) {
	a, b := AcquireSeq(), AcquireSeq()
	defer a.Release()
	defer b.Release()
	if a.m == b.m {
		t.Fatal("two held Seqs share a source")
	}
	if x, y := a.Next(), b.Next(); x[10:] == y[10:] {
		t.Fatalf("random parts equal: %s %s", x, y)
	}
}
