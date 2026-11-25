package customers

import (
	"context"
	"fmt"
	"strings"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/encryption"
)

type customerService struct {
	repo          CustomerRepository
	encryptionKey string
}

func newCustomerService(repo CustomerRepository, encryptionKey string) CustomerService {
	return &customerService{repo: repo, encryptionKey: encryptionKey}
}

func (s *customerService) Create(ctx context.Context, input domain.CustomerInput) (*domain.CustomerDetail, error) {
	if input.Name == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "name is required", Field: "name"}
	}

	// Encrypt payment method token before passing to repo.
	if pm := input.PaymentMethod; pm != nil {
		if pm.ProviderPaymentMethod == "" {
			return nil, &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "payment_method.provider_payment_method is required",
				Field:   "payment_method.provider_payment_method"}
		}
		enc, err := encryption.Encrypt(s.encryptionKey, []byte(pm.ProviderPaymentMethod))
		if err != nil {
			return nil, fmt.Errorf("encrypt payment method: %w", err)
		}
		pm.ProviderPaymentMethod = enc

		if pm.ProviderCustomerID != "" {
			enc2, err := encryption.Encrypt(s.encryptionKey, []byte(pm.ProviderCustomerID))
			if err != nil {
				return nil, fmt.Errorf("encrypt provider customer id: %w", err)
			}
			pm.ProviderCustomerID = enc2
		}
		input.PaymentMethod = pm
	}

	detail, err := s.repo.Create(ctx, input)
	if err != nil {
		if strings.Contains(err.Error(), "unique") || strings.Contains(err.Error(), "duplicate") {
			return nil, &domain.APIError{Code: "CONFLICT",
				Message: "customer already exists with that id", Field: "id"}
		}
		return nil, err
	}
	return detail, nil
}

func (s *customerService) List(ctx context.Context, f CustomerListFilter) (domain.CustomerListResponse, error) {
	return s.repo.List(ctx, f)
}

func (s *customerService) Get(ctx context.Context, id string) (*domain.CustomerDetail, error) {
	return s.repo.Get(ctx, id)
}

// Update returns the updated detail, the previous status (for audit), and any error.
// Returns (nil, "", nil) when the customer is not found.
func (s *customerService) Update(ctx context.Context, id string, patch domain.CustomerPatch) (*domain.CustomerDetail, string, error) {
	existing, err := s.repo.Get(ctx, id)
	if err != nil {
		return nil, "", err
	}
	if existing == nil {
		return nil, "", nil
	}

	if patch.Status != nil && *patch.Status != existing.Status {
		if err := validateStatusTransition(existing.Status, *patch.Status); err != nil {
			return nil, "", &domain.APIError{Code: "INVALID_STATUS_TRANSITION",
				Message: err.Error(), Field: "status"}
		}
	}

	detail, err := s.repo.Update(ctx, id, patch)
	if err != nil {
		return nil, "", err
	}
	return detail, existing.Status, nil
}

func (s *customerService) Delete(ctx context.Context, id string) (bool, error) {
	return s.repo.Delete(ctx, id)
}

func (s *customerService) UpsertPaymentMethod(ctx context.Context, customerID string, input domain.PaymentMethodInput) (*domain.PaymentMethod, error) {
	if input.ProviderPaymentMethod == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "provider_payment_method is required", Field: "provider_payment_method"}
	}

	exists, err := s.repo.ExistsCustomer(ctx, customerID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, &domain.APIError{Code: "NOT_FOUND", Message: "customer not found", Field: "id"}
	}

	pmEnc, err := encryption.Encrypt(s.encryptionKey, []byte(input.ProviderPaymentMethod))
	if err != nil {
		return nil, fmt.Errorf("encrypt payment method: %w", err)
	}
	var custIDEnc string
	if input.ProviderCustomerID != "" {
		custIDEnc, err = encryption.Encrypt(s.encryptionKey, []byte(input.ProviderCustomerID))
		if err != nil {
			return nil, fmt.Errorf("encrypt provider customer id: %w", err)
		}
	}

	return s.repo.UpsertPaymentMethod(ctx, customerID, paymentMethodRecord{
		Provider:                 input.Provider,
		ProviderCustomerIDEnc:    custIDEnc,
		ProviderPaymentMethodEnc: pmEnc,
		Type:                     input.Type,
		DisplayBrand:             input.DisplayBrand,
		DisplayLast4:             input.DisplayLast4,
		DisplayExpMonth:          input.DisplayExpMonth,
		DisplayExpYear:           input.DisplayExpYear,
		IsDefault:                input.IsDefault,
	})
}

func (s *customerService) UpsertAdyenPaymentMethod(ctx context.Context, customerID, recurringRef, shopperRef, brand, last4 string, expMonth, expYear int) (*domain.PaymentMethod, error) {
	pmEnc, err := encryption.Encrypt(s.encryptionKey, []byte(recurringRef))
	if err != nil {
		return nil, fmt.Errorf("encrypt adyen recurring reference: %w", err)
	}
	custIDEnc, err := encryption.Encrypt(s.encryptionKey, []byte(shopperRef))
	if err != nil {
		return nil, fmt.Errorf("encrypt adyen shopper reference: %w", err)
	}

	return s.repo.UpsertPaymentMethod(ctx, customerID, paymentMethodRecord{
		Provider:                 "adyen",
		ProviderCustomerIDEnc:    custIDEnc,
		ProviderPaymentMethodEnc: pmEnc,
		Type:                     "card",
		DisplayBrand:             brand,
		DisplayLast4:             last4,
		DisplayExpMonth:          expMonth,
		DisplayExpYear:           expYear,
		IsDefault:                true,
	})
}

func (s *customerService) UploadLogo(ctx context.Context, id, contentType string, data []byte) (string, error) {
	exists, err := s.repo.ExistsCustomer(ctx, id)
	if err != nil {
		return "", err
	}
	if !exists {
		return "", &domain.APIError{Code: "NOT_FOUND", Message: "customer not found", Field: "id"}
	}
	if err := s.repo.UpsertLogo(ctx, id, contentType, data); err != nil {
		return "", err
	}
	return fmt.Sprintf("/customers/%s/logo", id), nil
}

func (s *customerService) DeleteLogo(ctx context.Context, id string) (bool, error) {
	return s.repo.DeleteLogo(ctx, id)
}

func (s *customerService) GetLogo(ctx context.Context, id string) (string, []byte, error) {
	return s.repo.GetLogo(ctx, id)
}
