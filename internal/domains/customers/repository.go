package customers

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// CustomerRepository defines data access operations for the customers domain.
type CustomerRepository interface {
	// Create inserts a new customer and optional payment method in a single transaction.
	Create(ctx context.Context, input domain.CustomerInput) (*domain.CustomerDetail, error)
	// List returns a cursor-paginated list of customers with metadata.
	List(ctx context.Context, f CustomerListFilter) (domain.CustomerListResponse, error)
	// Get fetches a single customer by ID. Returns (nil, nil) when not found.
	Get(ctx context.Context, id string) (*domain.CustomerDetail, error)
	// Update applies a patch and returns the updated detail.
	Update(ctx context.Context, id string, patch domain.CustomerPatch) (*domain.CustomerDetail, error)
	// Delete removes a customer. Returns false when not found.
	Delete(ctx context.Context, id string) (found bool, err error)
	// UpsertPaymentMethod atomically replaces the customer's payment method.
	UpsertPaymentMethod(ctx context.Context, customerID string, rec paymentMethodRecord) (*domain.PaymentMethod, error)
	// ExistsCustomer returns true when the customer ID exists.
	ExistsCustomer(ctx context.Context, id string) (bool, error)
	// UpsertLogo stores or replaces the customer's logo binary.
	UpsertLogo(ctx context.Context, id, contentType string, data []byte) error
	// DeleteLogo removes the logo. Returns false when none existed.
	DeleteLogo(ctx context.Context, id string) (found bool, err error)
	// GetLogo returns content-type and raw bytes for the stored logo.
	GetLogo(ctx context.Context, id string) (contentType string, data []byte, err error)
}

// CustomerListFilter holds query parameters for customer listing.
type CustomerListFilter struct {
	After  string
	Status string
	Limit  int
}

// paymentMethodRecord holds pre-encrypted data ready for DB insertion.
type paymentMethodRecord struct {
	Provider                 string
	ProviderCustomerIDEnc    string
	ProviderPaymentMethodEnc string
	Type                     string
	DisplayBrand             string
	DisplayLast4             string
	DisplayExpMonth          int
	DisplayExpYear           int
	IsDefault                bool
}
