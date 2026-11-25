package invoices

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// Calculator is a function that computes a billing calculation for a subscription period.
// The invoices service depends on this abstraction rather than calling pricing.Compute directly.
type Calculator func(ctx context.Context, req domain.CalculateRequest) (*domain.CalculationResult, error)

// InvoiceService defines business operations for the invoices domain.
type InvoiceService interface {
	// Create resolves the billing period, computes billings, and creates the invoice.
	Create(ctx context.Context, input domain.InvoiceInput) (domain.Invoice, error)
	// BulkCreate generates invoices for every active customer up to cutoff.
	BulkCreate(ctx context.Context, cutoff time.Time) (domain.BulkInvoiceResult, error)
	// Get returns an invoice by ID.
	Get(ctx context.Context, id string) (domain.Invoice, error)
	// List returns invoices matching the filter.
	List(ctx context.Context, customerID, statusFilter string) ([]domain.Invoice, error)
	// ListEvents returns the event log for an invoice.
	ListEvents(ctx context.Context, invoiceID string) ([]domain.InvoiceEvent, error)
	// SendEmail records an email_sent event for the invoice.
	SendEmail(ctx context.Context, invoiceID string) error
	// MarkEmailViewed records an email_viewed event.
	MarkEmailViewed(ctx context.Context, invoiceID string) error
	// Charge validates the invoice state, calls the payment provider, and marks it paid.
	Charge(ctx context.Context, invoiceID string) (ChargeResult, error)
	// Archive transitions an invoice to the archived status.
	Archive(ctx context.Context, invoiceID string) (domain.Invoice, error)
	// RunAutoInvoicing processes all active subscriptions and creates invoices for
	// completed billing periods. Called by the background worker.
	RunAutoInvoicing(ctx context.Context) error
}

// ChargeResult holds the outcome of a successful payment charge.
type ChargeResult struct {
	// CreditApplied is prepaid credit used toward this invoice; Amount is what was left for the card.
	CreditApplied         decimal.Decimal
	Provider              string
	ProviderTransactionID string
	Amount                decimal.Decimal
	Currency              string
	Status                string
}
