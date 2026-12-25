// Package decisions answers one question synchronously: may this customer use
// this much more of a metric right now? It reads budgets with hard caps and
// prepaid wallets. Callers (a gateway, a worker, an agent) ask before doing
// the billable thing. The server does not block ingest on it.
package decisions

import (
	"context"
	"errors"
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Reason codes in a denial.
const (
	ReasonBudgetCap   = "budget_cap"
	ReasonWalletEmpty = "wallet_empty"
)

// Reason explains a denial.
type Reason struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Decision is the answer.
type Decision struct {
	Allow     bool     `json:"allow"`
	Reasons   []Reason `json:"reasons"`
	Remaining *string  `json:"budget_remaining,omitempty"`
	Balance   *string  `json:"wallet_balance,omitempty"`
	Currency  string   `json:"wallet_currency,omitempty"`
}

// Budgets is what a decision needs from the budgets service.
type Budgets interface {
	For(ctx context.Context, customerID, metricKey string) (*budgets.Status, error)
}

// Wallets is what a decision needs from the wallets service.
type Wallets interface {
	Balance(ctx context.Context, customerID string) (decimal.Decimal, string, bool, error)
}

// Decide checks a request for quantity more units. The budget and the wallet
// are read concurrently: the call is made before each billable action, so its
// latency is one round trip, not two.
func Decide(ctx context.Context, b Budgets, w Wallets, customerID, metricKey string, quantity decimal.Decimal) (Decision, error) {
	d := Decision{Allow: true, Reasons: []Reason{}}

	var (
		st             *budgets.Status
		bal            decimal.Decimal
		cur            string
		exists         bool
		budgetErr, err error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		st, budgetErr = b.For(ctx, customerID, metricKey)
	}()
	bal, cur, exists, err = w.Balance(ctx, customerID)
	<-done
	if budgetErr != nil {
		return d, budgetErr
	}
	if st != nil {
		rem := st.Limit.Sub(st.Usage)
		if rem.IsNegative() {
			rem = decimal.Zero
		}
		s := rem.String()
		d.Remaining = &s
		if st.HardCap && st.Usage.Add(quantity).GreaterThan(st.Limit) {
			d.Allow = false
			d.Reasons = append(d.Reasons, Reason{ReasonBudgetCap,
				"This would take usage past the hard cap of " + st.Limit.String() + " for the month"})
		}
	}

	if err != nil {
		return d, err
	}
	if exists {
		s := bal.String()
		d.Balance, d.Currency = &s, cur
		if !bal.IsPositive() {
			d.Allow = false
			d.Reasons = append(d.Reasons, Reason{ReasonWalletEmpty, "The prepaid balance is used up"})
		}
	}
	return d, nil
}

// Handler serves /v1/decisions.
type Handler struct {
	b   Budgets
	w   Wallets
	log zerolog.Logger
}

// New creates a Handler from the application container and the services it composes.
func New(app *container.App, b Budgets, w Wallets) *Handler {
	return &Handler{b: b, w: w, log: app.Log}
}

// Check handles POST /v1/decisions/check.
func (h *Handler) Check(c *fiber.Ctx) error {
	var in struct {
		CustomerID string `json:"customer_id"`
		MetricKey  string `json:"metric_key"`
		Quantity   string `json:"quantity"`
	}
	if !apperr.ReadJSON(c, &in) {
		return nil
	}
	if in.CustomerID == "" || in.MetricKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "customer_id and metric_key are required", "customer_id")
	}
	qty := decimal.NewFromInt(1)
	if strings.TrimSpace(in.Quantity) != "" {
		var err error
		if qty, err = decimal.NewFromString(strings.TrimSpace(in.Quantity)); err != nil || qty.IsNegative() {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "quantity must be a number, zero or more", "quantity")
		}
	}
	d, err := Decide(c.UserContext(), h.b, h.w, in.CustomerID, in.MetricKey, qty)
	if err != nil && !errors.Is(err, context.Canceled) {
		h.log.Error().Err(err).Msg("decision")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Decision failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, d)
}
