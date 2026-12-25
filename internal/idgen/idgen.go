// Package idgen provides deterministic ID and hash generation utilities.
package idgen

import (
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math/rand"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

// sources holds monotonic entropy readers, each with its own math/rand
// generator seeded from the system CSPRNG. A reader is used by one goroutine
// at a time, so no lock is taken per id.
//
// One process-wide locked reader made every goroutine queue on the same mutex:
// 131 ns per id from one goroutine, 678 ns per id with 32 goroutines calling
// at once (audit C-01). Before that, a new reader per call read crypto/rand for
// every id. ULIDs here are ordering keys, not secrets.
var sources = sync.Pool{New: func() any { return newSource() }}

func newSource() *ulid.MonotonicEntropy {
	var seed [8]byte
	if _, err := crand.Read(seed[:]); err != nil {
		// crypto/rand does not fail on supported platforms (Go 1.24+ panics
		// itself rather than return an error); keep the process going anyway.
		binary.LittleEndian.PutUint64(seed[:], uint64(time.Now().UnixNano()))
	}
	//nolint:gosec // ordering keys, not secrets; seeded from crypto/rand.
	rng := rand.New(rand.NewSource(int64(binary.LittleEndian.Uint64(seed[:]))))
	return ulid.Monotonic(rng, 0)
}

// Seq hands out ULIDs that strictly increase for as long as it is held. Use it
// where the order of ids matters within one unit of work: the events of one
// batch get their seq from one Seq, so their order is the order of the input.
//
// Ids from different Seq values that share a millisecond are ordered by their
// random part, not by the time they were made. Nothing orders concurrent
// requests, and several replicas never shared a source, so no caller can rely
// on that order.
//
// A Seq is not safe for concurrent use. Release returns it; it must not be
// used afterwards.
type Seq struct {
	m *ulid.MonotonicEntropy
}

// AcquireSeq takes a source for the caller's exclusive use.
func AcquireSeq() *Seq {
	return &Seq{m: sources.Get().(*ulid.MonotonicEntropy)}
}

// Next returns the next ULID: greater than every id this Seq returned before.
func (s *Seq) Next() string {
	return ulid.MustNew(ulid.Timestamp(time.Now()), s.m).String()
}

// Release returns the source to the pool.
func (s *Seq) Release() {
	sources.Put(s.m)
	s.m = nil
}

// NewULID returns a new ULID. Ids from one goroutine are not guaranteed to
// increase across calls; use a Seq when they must.
func NewULID() string {
	m := sources.Get().(*ulid.MonotonicEntropy)
	id := ulid.MustNew(ulid.Timestamp(time.Now()), m).String()
	sources.Put(m)
	return id
}

// HashKey returns the hex-encoded SHA-256 of key.
func HashKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

// SHA256Hex returns the hex-encoded SHA-256 of data.
func SHA256Hex(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}
