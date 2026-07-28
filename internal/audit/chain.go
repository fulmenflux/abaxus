package audit

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

// GenesisHash is the prev_hash of the first entry in a fresh chain (empty
// audit_logs table). It is a fixed, documented sentinel — not a hash of
// anything — so a genesis row is unambiguous when verifying.
const GenesisHash = "GENESIS"

// ChainInput is the set of fields hashed into the audit chain. It must match,
// field for field, what is actually persisted to audit_logs — Writer and the
// verify path both call ComputeChainHash so they can never drift apart.
type ChainInput struct {
	ID           string
	EventType    string
	EntityType   string
	EntityID     string
	Actor        string
	MetadataJSON []byte // raw bytes as stored (metadata is TEXT, not JSONB — see migrations.go)
	CreatedAt    time.Time
}

// ComputeChainHash returns the chain hash for an entry given the previous
// entry's hash (or GenesisHash for the first entry). A field separator
// ("\x1f", ASCII unit separator) guards against field-concatenation
// collisions (e.g. EntityType="a"+EntityID="bc" vs EntityType="ab"+EntityID="c").
func ComputeChainHash(prevHash string, in ChainInput) string {
	h := sha256.New()
	for _, part := range [][]byte{
		[]byte(prevHash),
		[]byte(in.ID),
		[]byte(in.EventType),
		[]byte(in.EntityType),
		[]byte(in.EntityID),
		[]byte(in.Actor),
		in.MetadataJSON,
		[]byte(in.CreatedAt.UTC().Format(time.RFC3339Nano)),
	} {
		h.Write(part)
		h.Write([]byte{0x1f})
	}
	return hex.EncodeToString(h.Sum(nil))
}
