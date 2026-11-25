// Package einvoice builds one canonical invoice from an issued invoice, the
// seller's details and the customer's, and renders it in an EU format.
//
// The canonical form follows the EN 16931 semantic model (the "BT" terms), so
// every format reads the same checked data. Adding a format means adding a
// Template: it validates what it needs and writes bytes. It never recomputes
// amounts.
package einvoice

import (
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// Party is the seller or the buyer.
type Party struct {
	Name        string `json:"name"`
	VATID       string `json:"vat_id,omitempty"`
	Street      string `json:"street,omitempty"`
	City        string `json:"city,omitempty"`
	PostalCode  string `json:"postal_code,omitempty"`
	Country     string `json:"country,omitempty"` // ISO 3166-1 alpha-2
	Email       string `json:"email,omitempty"`
	Phone       string `json:"phone,omitempty"`
	ContactName string `json:"contact_name,omitempty"`
}

// Seller is a Party plus what only the seller states.
type Seller struct {
	Party
	IBAN             string `json:"iban,omitempty"`
	VATRate          string `json:"vat_rate"`                       // percent, e.g. "19"
	VATExemptionNote string `json:"vat_exemption_reason,omitempty"` // required when the rate is 0
	PaymentTermsDays int    `json:"payment_terms_days"`
}

// Line is one invoice line.
type Line struct {
	ID        int
	Name      string
	Quantity  decimal.Decimal
	UnitPrice decimal.Decimal
	NetAmount decimal.Decimal
	UnitCode  string // UN/ECE Recommendation 20, "C62" is one unit
}

// Invoice is the canonical invoice. Amounts are in Currency, rounded to two
// decimals, and satisfy: net = sum of lines, tax = round(net * rate), gross = net + tax.
type Invoice struct {
	Number          string
	IssueDate       time.Time
	DueDate         time.Time
	PeriodStart     time.Time
	PeriodEnd       time.Time
	Currency        string
	BuyerReference  string
	Seller          Seller
	Buyer           Party
	TaxCategory     string          // "S" standard, "E" exempt
	TaxRate         decimal.Decimal // percent
	ExemptionNote   string
	Lines           []Line
	Net, Tax, Gross decimal.Decimal
}

// Problem is one thing that stops an invoice being valid in a format.
type Problem struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// Problems found while building. Base problems make the invoice wrong in every
// format (no number, no lines). Legal problems are missing party details that
// the regulated e-invoice formats need but a printable copy does not.
type Problems struct {
	Base  []Problem
	Legal []Problem
}

func round2(d decimal.Decimal) decimal.Decimal { return d.Round(2) }

// Build assembles the canonical invoice. buyerMeta are the customer's
// metadata keys: vat_id, street, city, postal_code, country, email, phone,
// contact_name, buyer_reference. The returned problems are about missing or
// wrong data for any format; each Template adds its own.
func Build(inv domain.Invoice, customerName string, buyerMeta map[string]string, seller Seller) (Invoice, Problems) {
	var probs Problems
	add := func(field, msg string) { probs.Base = append(probs.Base, Problem{field, msg}) }
	addLegal := func(field, msg string) { probs.Legal = append(probs.Legal, Problem{field, msg}) }

	c := Invoice{
		Number:         inv.Number,
		IssueDate:      inv.CreatedAt.UTC(),
		PeriodStart:    inv.PeriodStart.UTC(),
		PeriodEnd:      inv.PeriodEnd.UTC(),
		Currency:       strings.ToUpper(inv.Currency),
		BuyerReference: buyerMeta["buyer_reference"],
		Seller:         seller,
		Buyer: Party{
			Name: customerName, VATID: buyerMeta["vat_id"], Street: buyerMeta["street"], City: buyerMeta["city"],
			PostalCode: buyerMeta["postal_code"], Country: strings.ToUpper(buyerMeta["country"]),
			Email: buyerMeta["email"], Phone: buyerMeta["phone"], ContactName: buyerMeta["contact_name"],
		},
	}
	days := seller.PaymentTermsDays
	if days <= 0 {
		days = 30
	}
	c.DueDate = c.IssueDate.AddDate(0, 0, days)

	if inv.Number == "" {
		add("invoice.number", "the invoice has no number")
	}
	if len(c.Currency) != 3 {
		add("invoice.currency", "currency must be a 3-letter ISO 4217 code")
	}

	rate, err := decimal.NewFromString(strings.TrimSpace(seller.VATRate))
	if err != nil || rate.IsNegative() {
		add("seller.vat_rate", "VAT rate must be a number, 0 or more (set it in Settings, Invoice seller)")
		rate = decimal.Zero
	}
	c.TaxRate = rate
	if rate.IsPositive() {
		c.TaxCategory = "S"
	} else {
		c.TaxCategory = "E"
		c.ExemptionNote = strings.TrimSpace(seller.VATExemptionNote)
		if c.ExemptionNote == "" {
			add("seller.vat_exemption_reason", "a 0% rate needs an exemption reason (for example the legal basis)")
		}
	}

	n := 0
	for _, b := range inv.Billings {
		for _, li := range b.LineItems {
			n++
			amount := round2(li.Amount)
			qty := li.Quantity
			price := amount
			if !qty.IsZero() {
				price = amount.Div(qty).Round(6)
			}
			name := li.ChargeKey
			if li.MetricKey != "" && li.MetricKey != li.ChargeKey {
				name = fmt.Sprintf("%s (%s)", li.ChargeKey, li.MetricKey)
			}
			c.Lines = append(c.Lines, Line{ID: n, Name: name, Quantity: qty, UnitPrice: price, NetAmount: amount, UnitCode: "C62"})
			c.Net = c.Net.Add(amount)
		}
	}
	if len(c.Lines) == 0 {
		add("invoice.lines", "the invoice has no lines")
	}
	c.Tax = round2(c.Net.Mul(rate).Div(decimal.NewFromInt(100)))
	c.Gross = c.Net.Add(c.Tax)

	require := func(field, v, label string) {
		if strings.TrimSpace(v) == "" {
			addLegal(field, label+" is missing")
		}
	}
	require("seller.name", seller.Name, "the seller's name")
	require("seller.vat_id", seller.VATID, "the seller's VAT id")
	require("seller.street", seller.Street, "the seller's street")
	require("seller.city", seller.City, "the seller's city")
	require("seller.postal_code", seller.PostalCode, "the seller's postal code")
	require("seller.email", seller.Email, "the seller's email")
	if len(seller.Country) != 2 {
		addLegal("seller.country", "the seller's country must be a 2-letter ISO code")
	}
	require("buyer.name", c.Buyer.Name, "the customer's name")
	require("buyer.street", c.Buyer.Street, "the customer's street (customer metadata: street)")
	require("buyer.city", c.Buyer.City, "the customer's city (customer metadata: city)")
	require("buyer.postal_code", c.Buyer.PostalCode, "the customer's postal code (customer metadata: postal_code)")
	require("buyer.email", c.Buyer.Email, "the customer's email (customer metadata: email)")
	if len(c.Buyer.Country) != 2 {
		addLegal("buyer.country", "the customer's country must be a 2-letter ISO code (customer metadata: country)")
	}
	return c, probs
}
