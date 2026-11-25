package settings

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// SettingsRepository defines data access for the settings domain.
type SettingsRepository interface {
	// Get returns the settings row for the given section/page. Returns pgx.ErrNoRows when absent.
	Get(ctx context.Context, section, page string) (domain.SettingsRow, error)
	// Upsert creates or replaces the settings row and returns the persisted record.
	Upsert(ctx context.Context, inp SettingsUpsertInput) (domain.SettingsRow, error)
	// List returns all settings rows ordered by section_order, page_order.
	List(ctx context.Context) ([]domain.SettingsRow, error)
}

// SettingsUpsertInput holds validated fields for an upsert operation.
type SettingsUpsertInput struct {
	Section      string
	Page         string
	SectionOrder int
	PageOrder    int
	Settings     []byte
}
