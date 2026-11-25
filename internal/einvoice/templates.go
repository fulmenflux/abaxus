package einvoice

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"sort"
	"strings"
	"text/template"
	"time"
)

// Template renders a canonical invoice in one format.
type Template interface {
	ID() string
	Name() string
	ContentType() string
	// Validate returns what is missing or wrong for this format, given what
	// Build already found. An empty result means Render will produce a
	// document that can be submitted.
	Validate(inv Invoice, found Problems) []Problem
	Render(inv Invoice) ([]byte, error)
}

// Info describes a template for listings.
type Info struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	ContentType string `json:"content_type"`
	Status      string `json:"status"` // "available" or "planned"
	Note        string `json:"note,omitempty"`
}

var registry = map[string]Template{}

func register(t Template) { registry[t.ID()] = t }

func init() {
	register(ublTemplate{id: "ubl-peppol-bis3", name: "Peppol BIS Billing 3.0 (UBL 2.1)", profile: peppolProfile})
	register(ublTemplate{id: "xrechnung-ubl", name: "XRechnung 3.0 (UBL)", profile: xrechnungProfile, strict: true})
	register(ciiTemplate{})
	register(htmlTemplate{})
}

// Get returns a template by id.
func Get(id string) (Template, bool) { t, ok := registry[id]; return t, ok }

// planned are formats the engine is designed for but does not render yet.
var planned = []Info{
	{ID: "facturx", Name: "Factur-X / ZUGFeRD (PDF/A-3 with CII XML)", Status: "planned", Note: "needs a PDF/A-3 writer; the CII XML it carries is available as cii-en16931"},
	{ID: "fatturapa", Name: "FatturaPA (Italy, SdI)", Status: "planned"},
	{ID: "ksef-fa3", Name: "KSeF FA(3) (Poland)", Status: "planned"},
}

// List describes every template, available ones first.
func List() []Info {
	var out []Info
	for _, t := range registry {
		out = append(out, Info{ID: t.ID(), Name: t.Name(), ContentType: t.ContentType(), Status: "available"})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return append(out, planned...)
}

// ── UBL ──────────────────────────────────────────────────────────────────────

const (
	peppolProfile    = "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0"
	xrechnungProfile = "urn:cen.eu:en16931:2017#compliant#urn:xeinkauf.de:kosit:xrechnung_3.0"
	peppolProcess    = "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0"
)

type ublTemplate struct {
	id, name, profile string
	// strict adds what XRechnung demands on top of EN 16931.
	strict bool
}

func (t ublTemplate) ID() string          { return t.id }
func (t ublTemplate) Name() string        { return t.name }
func (t ublTemplate) ContentType() string { return "application/xml" }

func (t ublTemplate) Validate(inv Invoice, found Problems) []Problem {
	probs := append(append([]Problem{}, found.Base...), found.Legal...)
	if t.strict {
		if strings.TrimSpace(inv.BuyerReference) == "" {
			probs = append(probs, Problem{"buyer.buyer_reference", "XRechnung requires a buyer reference (customer metadata: buyer_reference, for example the Leitweg-ID)"})
		}
		if strings.TrimSpace(inv.Seller.ContactName) == "" {
			probs = append(probs, Problem{"seller.contact_name", "XRechnung requires a seller contact name"})
		}
		if strings.TrimSpace(inv.Seller.Phone) == "" {
			probs = append(probs, Problem{"seller.phone", "XRechnung requires a seller contact phone number"})
		}
		if strings.TrimSpace(inv.Seller.IBAN) == "" {
			probs = append(probs, Problem{"seller.iban", "XRechnung requires payment account details (seller IBAN)"})
		}
	}
	return probs
}

var ublFuncs = template.FuncMap{
	"date":  func(t time.Time) string { return t.Format("2006-01-02") },
	"money": func(d interface{ StringFixed(int32) string }) string { return d.StringFixed(2) },
	"qty":   func(d interface{ String() string }) string { return d.String() },
	"esc": func(s string) string {
		var b bytes.Buffer
		_ = xml.EscapeText(&b, []byte(s))
		return b.String()
	},
}

var ublTmpl = template.Must(template.New("ubl").Funcs(ublFuncs).Parse(`<?xml version="1.0" encoding="UTF-8"?>
{{if .Credit}}<CreditNote xmlns="urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">{{else}}<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">{{end}}
  <cbc:CustomizationID>{{.Profile}}</cbc:CustomizationID>
  <cbc:ProfileID>` + peppolProcess + `</cbc:ProfileID>
  <cbc:ID>{{esc .Inv.Number}}</cbc:ID>
  <cbc:IssueDate>{{date .Inv.IssueDate}}</cbc:IssueDate>
{{- if .Credit}}
  <cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>
  {{- if .Inv.Reason}}
  <cbc:Note>{{esc .Inv.Reason}}</cbc:Note>{{end}}
{{- else}}
  <cbc:DueDate>{{date .Inv.DueDate}}</cbc:DueDate>
  <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>
{{- end}}
  <cbc:DocumentCurrencyCode>{{.Inv.Currency}}</cbc:DocumentCurrencyCode>
  <cbc:BuyerReference>{{if .Inv.BuyerReference}}{{esc .Inv.BuyerReference}}{{else}}{{esc .Inv.Number}}{{end}}</cbc:BuyerReference>
  <cac:InvoicePeriod>
    <cbc:StartDate>{{date .Inv.PeriodStart}}</cbc:StartDate>
    <cbc:EndDate>{{date .Inv.PeriodEnd}}</cbc:EndDate>
  </cac:InvoicePeriod>
  {{- if .Credit}}
  <cac:BillingReference>
    <cac:InvoiceDocumentReference><cbc:ID>{{esc .Inv.OriginalNumber}}</cbc:ID></cac:InvoiceDocumentReference>
  </cac:BillingReference>{{end}}
  <cac:AccountingSupplierParty>
    <cac:Party>
      <cbc:EndpointID schemeID="EM">{{esc .Inv.Seller.Email}}</cbc:EndpointID>
      <cac:PartyName><cbc:Name>{{esc .Inv.Seller.Name}}</cbc:Name></cac:PartyName>
      <cac:PostalAddress>
        <cbc:StreetName>{{esc .Inv.Seller.Street}}</cbc:StreetName>
        <cbc:CityName>{{esc .Inv.Seller.City}}</cbc:CityName>
        <cbc:PostalZone>{{esc .Inv.Seller.PostalCode}}</cbc:PostalZone>
        <cac:Country><cbc:IdentificationCode>{{.Inv.Seller.Country}}</cbc:IdentificationCode></cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme>
        <cbc:CompanyID>{{esc .Inv.Seller.VATID}}</cbc:CompanyID>
        <cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme>
      </cac:PartyTaxScheme>
      <cac:PartyLegalEntity><cbc:RegistrationName>{{esc .Inv.Seller.Name}}</cbc:RegistrationName></cac:PartyLegalEntity>
      <cac:Contact>
        {{- if .Inv.Seller.ContactName}}
        <cbc:Name>{{esc .Inv.Seller.ContactName}}</cbc:Name>{{end}}
        {{- if .Inv.Seller.Phone}}
        <cbc:Telephone>{{esc .Inv.Seller.Phone}}</cbc:Telephone>{{end}}
        <cbc:ElectronicMail>{{esc .Inv.Seller.Email}}</cbc:ElectronicMail>
      </cac:Contact>
    </cac:Party>
  </cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty>
    <cac:Party>
      <cbc:EndpointID schemeID="EM">{{esc .Inv.Buyer.Email}}</cbc:EndpointID>
      <cac:PartyName><cbc:Name>{{esc .Inv.Buyer.Name}}</cbc:Name></cac:PartyName>
      <cac:PostalAddress>
        <cbc:StreetName>{{esc .Inv.Buyer.Street}}</cbc:StreetName>
        <cbc:CityName>{{esc .Inv.Buyer.City}}</cbc:CityName>
        <cbc:PostalZone>{{esc .Inv.Buyer.PostalCode}}</cbc:PostalZone>
        <cac:Country><cbc:IdentificationCode>{{.Inv.Buyer.Country}}</cbc:IdentificationCode></cac:Country>
      </cac:PostalAddress>
      {{- if .Inv.Buyer.VATID}}
      <cac:PartyTaxScheme>
        <cbc:CompanyID>{{esc .Inv.Buyer.VATID}}</cbc:CompanyID>
        <cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme>
      </cac:PartyTaxScheme>{{end}}
      <cac:PartyLegalEntity><cbc:RegistrationName>{{esc .Inv.Buyer.Name}}</cbc:RegistrationName></cac:PartyLegalEntity>
    </cac:Party>
  </cac:AccountingCustomerParty>
  {{- if .Inv.Seller.IBAN}}
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>58</cbc:PaymentMeansCode>
    <cac:PayeeFinancialAccount><cbc:ID>{{esc .Inv.Seller.IBAN}}</cbc:ID></cac:PayeeFinancialAccount>
  </cac:PaymentMeans>{{end}}
  {{- if not .Credit}}
  <cac:PaymentTerms><cbc:Note>Payable within {{.Days}} days of the invoice date</cbc:Note></cac:PaymentTerms>{{end}}
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Tax}}</cbc:TaxAmount>
    {{- range .Inv.TaxGroups}}
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="{{$.Inv.Currency}}">{{money .Taxable}}</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="{{$.Inv.Currency}}">{{money .Tax}}</cbc:TaxAmount>
      <cac:TaxCategory>
        <cbc:ID>{{.Category}}</cbc:ID>
        <cbc:Percent>{{qty .Rate}}</cbc:Percent>
        {{- if .Exemption}}
        <cbc:TaxExemptionReason>{{esc .Exemption}}</cbc:TaxExemptionReason>{{end}}
        <cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme>
      </cac:TaxCategory>
    </cac:TaxSubtotal>
    {{- end}}
  </cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Net}}</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Net}}</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Gross}}</cbc:TaxInclusiveAmount>
    {{- if .Inv.Prepaid.IsPositive}}
    <cbc:PrepaidAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Prepaid}}</cbc:PrepaidAmount>{{end}}
    <cbc:PayableAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Payable}}</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
{{- range .Inv.Lines}}
  <cac:{{$.LineTag}}>
    <cbc:ID>{{.ID}}</cbc:ID>
    <cbc:{{$.QtyTag}} unitCode="{{.UnitCode}}">{{qty .Quantity}}</cbc:{{$.QtyTag}}>
    <cbc:LineExtensionAmount currencyID="{{$.Inv.Currency}}">{{money .NetAmount}}</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>{{esc .Name}}</cbc:Name>
      <cac:ClassifiedTaxCategory>
        <cbc:ID>{{.TaxCategory}}</cbc:ID>
        <cbc:Percent>{{qty .TaxRate}}</cbc:Percent>
        <cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme>
      </cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="{{$.Inv.Currency}}">{{qty .UnitPrice}}</cbc:PriceAmount></cac:Price>
  </cac:{{$.LineTag}}>
{{- end}}
{{if .Credit}}</CreditNote>{{else}}</Invoice>{{end}}
`))

func (t ublTemplate) Render(inv Invoice) ([]byte, error) {
	days := int(inv.DueDate.Sub(inv.IssueDate).Hours() / 24)
	var b bytes.Buffer
	credit := inv.Kind == KindCreditNote
	lineTag, qtyTag := "InvoiceLine", "InvoicedQuantity"
	if credit {
		lineTag, qtyTag = "CreditNoteLine", "CreditedQuantity"
	}
	err := ublTmpl.Execute(&b, map[string]any{"Inv": inv, "Profile": t.profile, "Days": days,
		"Credit": credit, "LineTag": lineTag, "QtyTag": qtyTag})
	if err != nil {
		return nil, fmt.Errorf("render %s: %w", t.id, err)
	}
	return b.Bytes(), nil
}
