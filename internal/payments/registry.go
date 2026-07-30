package payments

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Factory constructs a Provider from that provider's raw settings JSON blob
// (the value stored under its key in the payment_processing settings row,
// e.g. the object under "stripe" or "adyen"). Each provider owns parsing and
// validating its own credential shape — Service never unmarshals a
// provider-specific credentials struct itself.
type Factory func(rawSettings json.RawMessage) (Provider, error)

// ProvidersRegistry maps a provider name (the same string stored in
// customers.billing_provider) to the Factory that builds it. Service holds
// only a *ProvidersRegistry and a name — it never references a concrete
// provider type. Adding a new provider means writing its Factory and calling
// Register; nothing in Service changes.
type ProvidersRegistry struct {
	mu        sync.RWMutex
	factories map[string]Factory
}

// NewProvidersRegistry returns an empty registry.
func NewProvidersRegistry() *ProvidersRegistry {
	return &ProvidersRegistry{factories: make(map[string]Factory)}
}

// Register adds or replaces the factory for name. Safe for concurrent use.
func (r *ProvidersRegistry) Register(name string, factory Factory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.factories[name] = factory
}

// New builds a Provider for name from rawSettings. Returns
// ErrUnsupportedProvider (wrapped) if no factory is registered for name.
func (r *ProvidersRegistry) New(name string, rawSettings json.RawMessage) (Provider, error) {
	r.mu.RLock()
	factory, ok := r.factories[name]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, name)
	}
	return factory(rawSettings)
}

// DefaultRegistry returns a registry with every provider shipped in this
// package already registered. Most callers (see NewService) just want this.
func DefaultRegistry() *ProvidersRegistry {
	r := NewProvidersRegistry()
	RegisterBuiltins(r)
	return r
}

// RegisterBuiltins registers every provider implemented in this package.
// Exposed separately from DefaultRegistry so a caller adding a custom or
// commercial-only provider can start from the built-ins and layer their own
// factory on top, without needing DefaultRegistry to know about it:
//
//	r := payments.NewProvidersRegistry()
//	payments.RegisterBuiltins(r)
//	r.Register("mycustomprovider", myFactory)
//	svc := payments.NewService(db, encKey, r)
func RegisterBuiltins(r *ProvidersRegistry) {
	r.Register("stripe", newStripeFromSettings)
	r.Register("adyen", newAdyenFromSettings)
	r.Register("worldpay", newWorldpayFromSettings)
}
