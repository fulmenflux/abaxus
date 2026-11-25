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
	ID          int
	Name        string
	Quantity    decimal.Decimal
	UnitPrice   decimal.Decimal
	NetAmount   decimal.Decimal
	UnitCode    string          // UN/ECE Recommendation 20, "C62" is one unit
	TaxCategory string          // "S" standard, "E" exempt
	TaxRate     decimal.Decimal // percent
}

// TaxGroup is the VAT for all lines with one category and rate.
type TaxGroup struct {
	Category  string
	Rate      decimal.Decimal
	Taxable   decimal.Decimal
	Tax       decimal.Decimal
	Exemption string // reason, for category E
}

// Kind of document.
const (
	KindInvoice    = "invoice"
	KindCreditNote = "credit_note"
)

// Invoice is the canonical document, an invoice or a credit note. Amounts are
// in Currency, rounded to two decimals, and satisfy: net = sum of lines,
// tax = sum over groups of round(taxable * rate), gross = net + tax,
// payable = gross - prepaid.
type Invoice struct {
	Kind            string
	Number          string
	OriginalNumber  string // the invoice a credit note corrects
	Reason          string
	IssueDate       time.Time
	DueDate         time.Time
	PeriodStart     time.Time
	PeriodEnd       time.Time
	Currency        string
	BuyerReference  string
	Seller          Seller
	Buyer           Party
	Lines           []Line
	TaxGroups       []TaxGroup
	Net, Tax, Gross decimal.Decimal
	Prepaid         decimal.Decimal // prepaid credit already applied
	Payable         decimal.Decimal
}

// SourceLine is a line as it comes from the billing data.
type SourceLine struct {
	Name     string
	Quantity decimal.Decimal
	Amount   decimal.Decimal
	TaxRate  string // percent; empty uses the seller's default
}

// Document is what a canonical invoice is built from.
type Document struct {
	Kind           string
	Number         string
	OriginalNumber string
	Reason         string
	IssuedAt       time.Time
	PeriodStart    time.Time
	PeriodEnd      time.Time
	Currency       string
	Lines          []SourceLine
	Prepaid        decimal.Decimal
}

// FromInvoice reads an issued invoice as a Document.
func FromInvoice(inv domain.Invoice) Document {
	d := Document{Kind: KindInvoice, Number: inv.Number, IssuedAt: inv.CreatedAt, PeriodStart: inv.PeriodStart,
		PeriodEnd: inv.PeriodEnd, Currency: inv.Currency, Prepaid: inv.CreditApplied}
	for _, b := range inv.Billings {
		for _, li := range b.LineItems {
			name := li.ChargeKey
			if li.MetricKey != "" && li.MetricKey != li.ChargeKey {
				name = fmt.Sprintf("%s (%s)", li.ChargeKey, li.MetricKey)
			}
			d.Lines = append(d.Lines, SourceLine{Name: name, Quantity: li.Quantity, Amount: li.Amount, TaxRate: li.TaxRate})
		}
	}
	return d
}

// FromCreditNote reads a credit note as a Document. Its lines are positive
// amounts: the document type says they are credited.
func FromCreditNote(cn domain.CreditNote) Document {
	d := Document{Kind: KindCreditNote, Number: cn.Number, OriginalNumber: cn.InvoiceNumber, Reason: cn.Reason,
		IssuedAt: cn.CreatedAt, PeriodStart: cn.PeriodStart, PeriodEnd: cn.PeriodEnd, Currency: cn.Currency}
	for _, li := range cn.Lines {
		d.Lines = append(d.Lines, SourceLine{Name: li.ChargeKey, Quantity: li.Quantity, Amount: li.Amount, TaxRate: li.TaxRate})
	}
	return d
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

// Build assembles the canonical document from an issued invoice. See BuildDocument.
func Build(inv domain.Invoice, customerName string, buyerMeta map[string]string, seller Seller) (Invoice, Problems) {
	return BuildDocument(FromInvoice(inv), customerName, buyerMeta, seller)
}

// BuildDocument assembles the canonical document. buyerMeta are the customer's
// metadata keys: vat_id, street, city, postal_code, country, email, phone,
// contact_name, buyer_reference. The returned problems are about missing or
// wrong data for any format; each Template adds its own.
func BuildDocument(doc Document, customerName string, buyerMeta map[string]string, seller Seller) (Invoice, Problems) {
	var probs Problems
	add := func(field, msg string) { probs.Base = append(probs.Base, Problem{field, msg}) }
	addLegal := func(field, msg string) { probs.Legal = append(probs.Legal, Problem{field, msg}) }

	kind := doc.Kind
	if kind == "" {
		kind = KindInvoice
	}
	c := Invoice{
		Kind:           kind,
		Number:         doc.Number,
		OriginalNumber: doc.OriginalNumber,
		Reason:         doc.Reason,
		IssueDate:      doc.IssuedAt.UTC(),
		PeriodStart:    doc.PeriodStart.UTC(),
		PeriodEnd:      doc.PeriodEnd.UTC(),
		Currency:       strings.ToUpper(doc.Currency),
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

	if doc.Number == "" {
		add("invoice.number", "the document has no number")
	}
	if kind == KindCreditNote && doc.OriginalNumber == "" {
		add("invoice.original_number", "a credit note must name the invoice it corrects")
	}
	if len(c.Currency) != 3 {
		add("invoice.currency", "currency must be a 3-letter ISO 4217 code")
	}

	defaultRate, err := decimal.NewFromString(strings.TrimSpace(seller.VATRate))
	if err != nil || defaultRate.IsNegative() {
		add("seller.vat_rate", "VAT rate must be a number, 0 or more (set it in Settings, Invoicing)")
		defaultRate = decimal.Zero
	}
	exemption := strings.TrimSpace(seller.VATExemptionNote)

	groups := map[string]*TaxGroup{}
	var order []string
	for i, sl := range doc.Lines {
		rate := defaultRate
		if sl.TaxRate != "" {
			r, err := decimal.NewFromString(sl.TaxRate)
			if err != nil || r.IsNegative() {
				add(fmt.Sprintf("lines[%d].tax_rate", i), "the line's VAT rate is not a number")
			} else {
				rate = r
			}
		}
		cat := "E"
		if rate.IsPositive() {
			cat = "S"
		}
		amount := round2(sl.Amount)
		price := amount
		if !sl.Quantity.IsZero() {
			price = amount.Div(sl.Quantity).Round(6)
		}
		c.Lines = append(c.Lines, Line{ID: i + 1, Name: sl.Name, Quantity: sl.Quantity, UnitPrice: price, NetAmount: amount,
			UnitCode: "C62", TaxCategory: cat, TaxRate: rate})
		c.Net = c.Net.Add(amount)

		key := cat + "/" + rate.String()
		g := groups[key]
		if g == nil {
			g = &TaxGroup{Category: cat, Rate: rate}
			if cat == "E" {
				g.Exemption = exemption
			}
			groups[key] = g
			order = append(order, key)
		}
		g.Taxable = g.Taxable.Add(amount)
	}
	for _, k := range order {
		g := groups[k]
		g.Tax = round2(g.Taxable.Mul(g.Rate).Div(decimal.NewFromInt(100)))
		if g.Category == "E" && g.Exemption == "" {
			add("seller.vat_exemption_reason", "a 0% rate needs an exemption reason (for example the legal basis)")
		}
		c.TaxGroups = append(c.TaxGroups, *g)
		c.Tax = c.Tax.Add(g.Tax)
	}
	if len(c.Lines) == 0 {
		add("invoice.lines", "the document has no lines")
	}
	c.Gross = c.Net.Add(c.Tax)
	c.Prepaid = round2(doc.Prepaid)
	c.Payable = c.Gross.Sub(c.Prepaid)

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
