package auditlogs

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/domain"
)

// Verify recomputes the hash chain from GenesisHash and reports the first
// break, if any (ADR-004). Extracted from Handler.Verify so the Usage Ledger
// Interface's Core implementation (internal/ledger, ADR-007) can reuse the
// exact same chain-verification logic the HTTP endpoint serves, rather than
// re-implementing it.
func Verify(ctx context.Context, repo AuditLogRepository) (domain.AuditVerifyResult, error) {
	items, err := repo.ListForVerify(ctx)
	if err != nil {
		return domain.AuditVerifyResult{}, err
	}

	result := domain.AuditVerifyResult{Valid: true, ComputedAt: time.Now().UTC()}
	expectedPrev := audit.GenesisHash
	for _, a := range items {
		result.CheckedCount++
		expectedHash := audit.ComputeChainHash(expectedPrev, audit.ChainInput{
			ID: a.ID, EventType: a.EventType, EntityType: a.EntityType, EntityID: a.EntityID,
			Actor: a.Actor, MetadataJSON: a.Metadata, CreatedAt: a.CreatedAt,
		})
		if a.PrevHash != expectedPrev || a.Hash != expectedHash {
			result.Valid = false
			seq := a.Seq
			result.BrokenAtSeq = &seq
			result.BrokenAtID = a.ID
			break
		}
		expectedPrev = a.Hash
	}
	return result, nil
}
