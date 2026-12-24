// Package idgen provides deterministic ID and hash generation utilities.
package idgen

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/oklog/ulid/v2"
)

// entropy is one process-wide, locked, monotonic source seeded from the
// system CSPRNG. Building a new Monotonic reader per call read crypto/rand for
// every id, which was a third of the API's CPU at 100k events/s (profile in
// bench/README.md). ULIDs here are ordering keys, not secrets.
var entropy = ulid.DefaultEntropy()

// NewULID returns a new monotonic ULID string.
func NewULID() string {
	return ulid.MustNew(ulid.Timestamp(time.Now()), entropy).String()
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
