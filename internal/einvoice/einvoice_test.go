package einvoice

import (
	"encoding/xml"
	"strings"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dec(s string) decimal.Decimal { return decimal.RequireFromString(s) }

func sample() (domain.Invoice, map[string]string, Seller) {
	inv := domain.Invoice{
		ID: "inv_1", Number: "INV-000042", Currency: "eur",
		CreatedAt:   time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC),
		PeriodStart: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC),
		PeriodEnd:   time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
		Billings: []domain.InvoiceSubscriptionBilling{{LineItems: []domain.LineItem{
			{ChargeKey: "tokens", MetricKey: "llm_tokens", Quantity: dec("1500000"), Amount: dec("30.004")},
			{ChargeKey: "base", MetricKey: "base", Quantity: dec("1"), Amount: dec("49.995")},
		}}},
	}
	buyer := map[string]string{"vat_id": "DE123456789", "street": "Hauptstr. 1", "city": "Berlin", "postal_code": "10115",
		"country": "de", "email": "ap@acme.de", "buyer_reference": "04011000-12345-34"}
	seller := Seller{
		Party: Party{Name: "Tom & Jerry B.V.", VATID: "NL001234567B01", Street: "Dam 1", City: "Amsterdam", PostalCode: "1012 JS",
			Country: "NL", Email: "billing@tj.example", Phone: "+31 20 000 0000", ContactName: "A. Jansen"},
		IBAN: "NL91ABNA0417164300", VATRate: "21", PaymentTermsDays: 14,
	}
	return inv, buyer, seller
}

func TestBuildAmountsAddUp(t *testing.T) {
	inv, buyer, seller := sample()
	c, probs := Build(inv, "Acme GmbH", buyer, seller)
	assert.Empty(t, probs.Base)
	assert.Empty(t, probs.Legal)

	assert.Equal(t, "EUR", c.Currency)
	assert.Equal(t, "DE", c.Buyer.Country)
	// 30.004 -> 30.00 and 49.995 -> 50.00 (each line rounds on its own)
	assert.Equal(t, "30", c.Lines[0].NetAmount.String())
	assert.Equal(t, "50", c.Lines[1].NetAmount.String())
	assert.Equal(t, "80", c.Net.String(), "net is the sum of the rounded lines")
	assert.Equal(t, "16.8", c.Tax.String())
	assert.Equal(t, "96.8", c.Gross.String())
	require.Len(t, c.TaxGroups, 1)
	assert.Equal(t, "S", c.TaxGroups[0].Category)
	assert.Equal(t, "96.8", c.Payable.String())
	assert.Equal(t, 14, int(c.DueDate.Sub(c.IssueDate).Hours()/24))
}

func TestZeroRateNeedsAReason(t *testing.T) {
	inv, buyer, seller := sample()
	seller.VATRate = "0"
	c, probs := Build(inv, "Acme GmbH", buyer, seller)
	require.Len(t, probs.Base, 1)
	assert.Equal(t, "seller.vat_exemption_reason", probs.Base[0].Field)
	assert.Equal(t, "E", c.TaxGroups[0].Category)

	seller.VATExemptionNote = "Reverse charge, Article 196 Directive 2006/112/EC"
	_, probs = Build(inv, "Acme GmbH", buyer, seller)
	assert.Empty(t, probs.Base)
}

func TestMissingDetailsAreNamed(t *testing.T) {
	inv, _, seller := sample()
	inv.Number = ""
	inv.Billings = nil
	seller.VATID = ""
	_, probs := Build(inv, "", map[string]string{}, seller)

	base := fields(probs.Base)
	assert.Contains(t, base, "invoice.number")
	assert.Contains(t, base, "invoice.lines")
	legal := fields(probs.Legal)
	for _, f := range []string{"seller.vat_id", "buyer.name", "buyer.street", "buyer.country", "buyer.email"} {
		assert.Contains(t, legal, f)
	}
}

func fields(ps []Problem) []string {
	var out []string
	for _, p := range ps {
		out = append(out, p.Field)
	}
	return out
}

func TestUBLIsWellFormedAndEscaped(t *testing.T) {
	inv, buyer, seller := sample()
	c, probs := Build(inv, "Acme <GmbH> & Co", buyer, seller)
	tpl, ok := Get("ubl-peppol-bis3")
	require.True(t, ok)
	require.Empty(t, tpl.Validate(c, probs))

	out, err := tpl.Render(c)
	require.NoError(t, err)
	s := string(out)

	var doc struct {
		XMLName xml.Name
		ID      string `xml:"ID"`
	}
	require.NoError(t, xml.Unmarshal(out, &doc), "well-formed XML")
	assert.Equal(t, "Invoice", doc.XMLName.Local)
	assert.Equal(t, "INV-000042", doc.ID)

	assert.Contains(t, s, "Acme &lt;GmbH&gt; &amp; Co", "text is escaped")
	assert.Contains(t, s, "Tom &amp; Jerry B.V.")
	assert.Contains(t, s, "urn:fdc:peppol.eu:2017:poacc:billing:3.0")
	assert.Contains(t, s, `<cbc:PayableAmount currencyID="EUR">96.80</cbc:PayableAmount>`)
	assert.Contains(t, s, `<cbc:TaxAmount currencyID="EUR">16.80</cbc:TaxAmount>`)
	assert.Equal(t, 2, strings.Count(s, "<cac:InvoiceLine>"))
	assert.Contains(t, s, "<cbc:DueDate>2026-12-08</cbc:DueDate>")

	// UBL is order-sensitive: header, parties, payment, tax, totals, lines.
	order := []string{"<cbc:ID>INV-000042", "<cac:AccountingSupplierParty>", "<cac:AccountingCustomerParty>",
		"<cac:PaymentMeans>", "<cac:TaxTotal>", "<cac:LegalMonetaryTotal>", "<cac:InvoiceLine>"}
	last := -1
	for _, el := range order {
		i := strings.Index(s, el)
		require.GreaterOrEqual(t, i, 0, el)
		assert.Greater(t, i, last, "%s is out of order", el)
		last = i
	}
}

func TestXRechnungIsStricter(t *testing.T) {
	inv, buyer, seller := sample()
	delete(buyer, "buyer_reference")
	seller.ContactName, seller.Phone, seller.IBAN = "", "", ""
	c, probs := Build(inv, "Acme GmbH", buyer, seller)

	peppol, _ := Get("ubl-peppol-bis3")
	assert.Empty(t, peppol.Validate(c, probs), "EN 16931 itself does not need these")

	x, _ := Get("xrechnung-ubl")
	got := fields(x.Validate(c, probs))
	assert.ElementsMatch(t, []string{"buyer.buyer_reference", "seller.contact_name", "seller.phone", "seller.iban"}, got)

	out, err := x.Render(c)
	require.NoError(t, err)
	assert.Contains(t, string(out), "xrechnung_3.0")
}

func TestHTMLNeedsOnlyANumberAndLines(t *testing.T) {
	inv, _, seller := sample()
	c, probs := Build(inv, "Acme", map[string]string{}, seller)
	assert.NotEmpty(t, probs.Legal, "buyer details are missing")
	tpl, _ := Get("html")
	assert.Empty(t, tpl.Validate(c, probs), "a printable copy does not need legal details")
	out, err := tpl.Render(c)
	require.NoError(t, err)
	assert.Contains(t, string(out), "Invoice INV-000042")
	assert.Contains(t, string(out), "96.80")
}

func TestListShowsAvailableAndPlanned(t *testing.T) {
	status := map[string]string{}
	for _, i := range List() {
		status[i.ID] = i.Status
	}
	assert.Equal(t, "available", status["ubl-peppol-bis3"])
	assert.Equal(t, "available", status["xrechnung-ubl"])
	assert.Equal(t, "available", status["html"])
	assert.Equal(t, "planned", status["facturx"])
}

func TestPerLineVATGroupsAndRounds(t *testing.T) {
	inv, buyer, seller := sample()
	inv.Billings[0].LineItems[0].TaxRate = "9"  // 30.00 at 9%
	inv.Billings[0].LineItems[1].TaxRate = "21" // 50.00 at 21%
	c, probs := Build(inv, "Acme GmbH", buyer, seller)
	assert.Empty(t, probs.Base)
	require.Len(t, c.TaxGroups, 2)
	assert.Equal(t, "2.7", c.TaxGroups[0].Tax.String())
	assert.Equal(t, "10.5", c.TaxGroups[1].Tax.String())
	assert.Equal(t, "13.2", c.Tax.String())
	assert.Equal(t, "93.2", c.Gross.String())

	tpl, _ := Get("ubl-peppol-bis3")
	out, err := tpl.Render(c)
	require.NoError(t, err)
	s := string(out)
	assert.Equal(t, 2, strings.Count(s, "<cac:TaxSubtotal>"))
	assert.Contains(t, s, "<cbc:Percent>9</cbc:Percent>")
	assert.Contains(t, s, "<cbc:Percent>21</cbc:Percent>")
}

func TestPrepaidCreditReducesWhatIsPayable(t *testing.T) {
	inv, buyer, seller := sample()
	inv.CreditApplied = dec("40")
	c, _ := Build(inv, "Acme GmbH", buyer, seller)
	assert.Equal(t, "96.8", c.Gross.String())
	assert.Equal(t, "56.8", c.Payable.String())
	for _, id := range []string{"ubl-peppol-bis3", "cii-en16931"} {
		tpl, _ := Get(id)
		out, err := tpl.Render(c)
		require.NoError(t, err)
		assert.Contains(t, string(out), "40.00", id)
		assert.Contains(t, string(out), "56.80", id)
	}
}

func TestCreditNoteRendersInBothXMLFormats(t *testing.T) {
	_, buyer, seller := sample()
	doc := Document{Kind: KindCreditNote, Number: "CN-000001", OriginalNumber: "INV-000042", Reason: "Billed twice",
		IssuedAt: time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC), PeriodStart: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC),
		PeriodEnd: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), Currency: "EUR",
		Lines: []SourceLine{{Name: "Correction", Quantity: dec("1"), Amount: dec("30")}}}
	c, probs := BuildDocument(doc, "Acme GmbH", buyer, seller)
	require.Empty(t, probs.Base)

	ubl, _ := Get("ubl-peppol-bis3")
	out, err := ubl.Render(c)
	require.NoError(t, err)
	s := string(out)
	var root struct{ XMLName xml.Name }
	require.NoError(t, xml.Unmarshal(out, &root))
	assert.Equal(t, "CreditNote", root.XMLName.Local)
	assert.Contains(t, s, "<cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>")
	assert.Contains(t, s, "<cac:InvoiceDocumentReference><cbc:ID>INV-000042</cbc:ID>")
	assert.Contains(t, s, "<cac:CreditNoteLine>")
	assert.Contains(t, s, "<cbc:CreditedQuantity")
	assert.NotContains(t, s, "InvoicedQuantity")
	assert.NotContains(t, s, "DueDate")

	cii, _ := Get("cii-en16931")
	out, err = cii.Render(c)
	require.NoError(t, err)
	require.NoError(t, xml.Unmarshal(out, &root))
	assert.Equal(t, "CrossIndustryInvoice", root.XMLName.Local)
	assert.Contains(t, string(out), "<ram:TypeCode>381</ram:TypeCode>")
	assert.Contains(t, string(out), "<ram:IssuerAssignedID>INV-000042</ram:IssuerAssignedID>")

	_, probs = BuildDocument(Document{Kind: KindCreditNote, Number: "CN-2", Currency: "EUR",
		Lines: []SourceLine{{Name: "x", Quantity: dec("1"), Amount: dec("1")}}}, "A", buyer, seller)
	assert.Contains(t, fields(probs.Base), "invoice.original_number", "a credit note must name its invoice")
}

func TestCIIIsWellFormedAndOrdered(t *testing.T) {
	inv, buyer, seller := sample()
	c, probs := Build(inv, "Acme <GmbH> & Co", buyer, seller)
	tpl, _ := Get("cii-en16931")
	require.Empty(t, tpl.Validate(c, probs))
	out, err := tpl.Render(c)
	require.NoError(t, err)
	var root struct{ XMLName xml.Name }
	require.NoError(t, xml.Unmarshal(out, &root))
	s := string(out)
	assert.Contains(t, s, "Acme &lt;GmbH&gt; &amp; Co")
	assert.Contains(t, s, `<ram:SpecifiedTaxRegistration><ram:ID schemeID="VA">NL001234567B01</ram:ID>`)
	last := -1
	for _, el := range []string{"<rsm:ExchangedDocument>", "<ram:IncludedSupplyChainTradeLineItem>", "<ram:ApplicableHeaderTradeAgreement>",
		"<ram:ApplicableHeaderTradeDelivery/>", "<ram:ApplicableHeaderTradeSettlement>", "<ram:SpecifiedTradeSettlementHeaderMonetarySummation>"} {
		i := strings.Index(s, el)
		require.GreaterOrEqual(t, i, 0, el)
		assert.Greater(t, i, last, "%s out of order", el)
		last = i
	}
}
