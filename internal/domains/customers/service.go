package customers

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// CustomerService defines business operations for the customers domain.
type CustomerService interface {
	// Create validates input, encrypts any payment method token, and creates the customer.
	Create(ctx context.Context, input domain.CustomerInput) (*domain.CustomerDetail, error)
	// List returns a paginated customer list.
	List(ctx context.Context, f CustomerListFilter) (domain.CustomerListResponse, error)
	// Get returns a customer by ID. Returns (nil, nil) when not found.
	Get(ctx context.Context, id string) (*domain.CustomerDetail, error)
	// Update applies a patch after validating status transitions.
	// Returns (nil, nil) when the customer is not found.
	Update(ctx context.Context, id string, patch domain.CustomerPatch) (*domain.CustomerDetail, string, error)
	// Delete removes a customer. Returns false when not found.
	Delete(ctx context.Context, id string) (found bool, err error)
	// UpsertPaymentMethod encrypts the token and replaces the stored payment method.
	UpsertPaymentMethod(ctx context.Context, customerID string, input domain.PaymentMethodInput) (*domain.PaymentMethod, error)
	// UpsertAdyenPaymentMethod stores an Adyen recurring reference as a payment method.
	UpsertAdyenPaymentMethod(ctx context.Context, customerID, recurringRef, shopperRef, brand, last4 string, expMonth, expYear int) (*domain.PaymentMethod, error)
	// UploadLogo validates and stores the customer logo.
	UploadLogo(ctx context.Context, id, contentType string, data []byte) (logoURL string, err error)
	// DeleteLogo removes the logo. Returns false when not found.
	DeleteLogo(ctx context.Context, id string) (found bool, err error)
	// GetLogo returns the raw logo bytes and content type.
	GetLogo(ctx context.Context, id string) (contentType string, data []byte, err error)
}
