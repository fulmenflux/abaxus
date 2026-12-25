package invoices

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// InvoiceRepository defines data access operations for the invoices domain.
type InvoiceRepository interface {
	CreditStore
	// GetByID returns an invoice by primary key. Returns pgx.ErrNoRows when not found.
	GetByID(ctx context.Context, id string) (domain.Invoice, error)
	// GetByIdempotencyKey returns an existing invoice for the key. Returns pgx.ErrNoRows when absent.
	GetByIdempotencyKey(ctx context.Context, key string) (domain.Invoice, error)
	// List returns invoices matching the filter.
	List(ctx context.Context, f InvoiceListFilter) ([]domain.Invoice, error)
	// Insert persists a new invoice row. ON CONFLICT DO NOTHING on idempotency_key.
	Insert(ctx context.Context, inp InvoiceInsertInput) (domain.Invoice, error)
	// UpdateStatus sets the invoice status by ID.
	UpdateStatus(ctx context.Context, id, status string) error
	// GetForCharge loads fields needed to execute a charge. Returns pgx.ErrNoRows when absent.
	GetForCharge(ctx context.Context, id string) (InvoiceForCharge, error)
	// GetCustomerID returns the customer_id for the invoice. Returns pgx.ErrNoRows when absent.
	GetCustomerID(ctx context.Context, invoiceID string) (string, error)
	// GetCustomerName returns the customer name (empty string if not found).
	GetCustomerName(ctx context.Context, customerID string) string
	// ExistsInvoice returns true when the invoice ID exists.
	ExistsInvoice(ctx context.Context, id string) (bool, error)
	// LogEvent appends an event record for the invoice.
	LogEvent(ctx context.Context, invoiceID, eventType, actor string, meta any) error
	// ListEvents returns all events for the invoice ordered by created_at ASC.
	ListEvents(ctx context.Context, invoiceID string) ([]domain.InvoiceEvent, error)
	// GetLastInvoicePeriodEnd returns (periodEnd, true, nil) when a prior invoice exists.
	GetLastInvoicePeriodEnd(ctx context.Context, customerID string) (time.Time, bool, error)
	// GetSubscriptionStartDate returns the start_date for a subscription ID.
	GetSubscriptionStartDate(ctx context.Context, subID string) (time.Time, error)
	// ListActiveCustomerIDs returns all customer IDs with status = 'active'.
	ListActiveCustomerIDs(ctx context.Context) ([]string, error)
	// HasOutstandingIssuedInvoice returns true when the customer has any invoice with status = 'issued'.
	HasOutstandingIssuedInvoice(ctx context.Context, customerID string) (bool, error)
	// ListActiveSubscriptionIDsForCustomer returns active subscription IDs for a customer.
	ListActiveSubscriptionIDsForCustomer(ctx context.Context, customerID string) ([]string, error)
	// ListActiveSubscriptionsForAutoInvoicing returns all active subscriptions with the
	// fields needed by the background auto-invoicing worker.
	ListActiveSubscriptionsForAutoInvoicing(ctx context.Context) ([]ActiveSubscriptionRow, error)
	// ExistingIdempotencyKeys returns which of keys already name an invoice,
	// in a few statements whatever the number of keys.
	ExistingIdempotencyKeys(ctx context.Context, keys []string) (map[string]bool, error)
	// BulkInvoicingInputs reads, for every customer of the project at once,
	// what bulk invoicing used to read customer by customer.
	BulkInvoicingInputs(ctx context.Context) (BulkInputs, error)
}

// BulkInputs is what bulk invoicing needs to know about every customer of
// the project, read in three statements: the answers of
// HasOutstandingIssuedInvoice, ListActiveSubscriptionIDsForCustomer (with each
// subscription's start date) and GetLastInvoicePeriodEnd.
type BulkInputs struct {
	OutstandingIssued map[string]bool                // customer -> has an issued invoice
	Subscriptions     map[string][]SubscriptionStart // customer -> active subscriptions, in table order
	LastPeriodEnd     map[string]time.Time           // customer -> latest period_end of its invoices
}

// SubscriptionStart is an active subscription and its start date.
type SubscriptionStart struct {
	ID        string
	StartDate time.Time
}

// InvoiceListFilter holds query parameters for invoice listing.
type InvoiceListFilter struct {
	CustomerID   string
	StatusFilter string // "" = exclude archived | "all" = all | "archived" | specific status
}

// InvoiceInsertInput holds all fields needed to create an invoice row.
type InvoiceInsertInput struct {
	CustomerID     string
	Billings       []domain.InvoiceSubscriptionBilling
	Total          decimal.Decimal
	Currency       string
	Source         string
	IdempotencyKey string
	PeriodStart    time.Time
	PeriodEnd      time.Time
}

// InvoiceForCharge holds the fields loaded for charge execution.
// CreditStore records how much prepaid credit an invoice used.
type CreditStore interface {
	// CreditState returns the credit applied and the current attempt number.
	CreditState(ctx context.Context, invoiceID string) (applied decimal.Decimal, attempt int, err error)
	// SetCredit records the credit applied and the attempt number.
	SetCredit(ctx context.Context, invoiceID string, applied decimal.Decimal, attempt int) error
}

type InvoiceForCharge struct {
	CustomerID  string
	Currency    string
	Status      string
	TotalAmount decimal.Decimal
}

// ActiveSubscriptionRow holds subscription fields needed by the auto-invoicing worker.
type ActiveSubscriptionRow struct {
	ProjectID  string
	ID         string
	CustomerID string
	StartDate  time.Time
	EndDate    *time.Time
}
