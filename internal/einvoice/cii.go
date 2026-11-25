package einvoice

import (
	"bytes"
	"fmt"
	"text/template"
	"time"
)

// ciiTemplate renders UN/CEFACT Cross Industry Invoice (D16B) at the EN 16931
// profile, which is what Factur-X's XML and ZUGFeRD's EN 16931 profile carry.
type ciiTemplate struct{}

func (ciiTemplate) ID() string          { return "cii-en16931" }
func (ciiTemplate) Name() string        { return "UN/CEFACT CII, EN 16931 profile" }
func (ciiTemplate) ContentType() string { return "application/xml" }

func (ciiTemplate) Validate(_ Invoice, found Problems) []Problem {
	return append(append([]Problem{}, found.Base...), found.Legal...)
}

var ciiFuncs = template.FuncMap{
	"d102":  func(t time.Time) string { return t.Format("20060102") },
	"money": ublFuncs["money"],
	"qty":   ublFuncs["qty"],
	"esc":   ublFuncs["esc"],
}

const ciiParty = `
        <ram:Name>{{esc .Name}}</ram:Name>
        {{- if .ContactName}}
        <ram:DefinedTradeContact>
          <ram:PersonName>{{esc .ContactName}}</ram:PersonName>
          {{- if .Phone}}
          <ram:TelephoneUniversalCommunication><ram:CompleteNumber>{{esc .Phone}}</ram:CompleteNumber></ram:TelephoneUniversalCommunication>{{end}}
          <ram:EmailURIUniversalCommunication><ram:URIID>{{esc .Email}}</ram:URIID></ram:EmailURIUniversalCommunication>
        </ram:DefinedTradeContact>{{end}}
        <ram:PostalTradeAddress>
          <ram:PostcodeCode>{{esc .PostalCode}}</ram:PostcodeCode>
          <ram:LineOne>{{esc .Street}}</ram:LineOne>
          <ram:CityName>{{esc .City}}</ram:CityName>
          <ram:CountryID>{{.Country}}</ram:CountryID>
        </ram:PostalTradeAddress>
        <ram:URIUniversalCommunication><ram:URIID schemeID="EM">{{esc .Email}}</ram:URIID></ram:URIUniversalCommunication>
        {{- if .VATID}}
        <ram:SpecifiedTaxRegistration><ram:ID schemeID="VA">{{esc .VATID}}</ram:ID></ram:SpecifiedTaxRegistration>{{end}}`

var ciiTmpl = template.Must(template.New("cii").Funcs(ciiFuncs).Parse(`<?xml version="1.0" encoding="UTF-8"?>
<rsm:CrossIndustryInvoice xmlns:rsm="urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100" xmlns:ram="urn:un:unece:uncefact:data:standard:ReusableAggregateBusinessInformationEntity:100" xmlns:udt="urn:un:unece:uncefact:data:standard:UnqualifiedDataType:100">
  <rsm:ExchangedDocumentContext>
    <ram:GuidelineSpecifiedDocumentContextParameter><ram:ID>urn:cen.eu:en16931:2017</ram:ID></ram:GuidelineSpecifiedDocumentContextParameter>
  </rsm:ExchangedDocumentContext>
  <rsm:ExchangedDocument>
    <ram:ID>{{esc .Inv.Number}}</ram:ID>
    <ram:TypeCode>{{.TypeCode}}</ram:TypeCode>
    <ram:IssueDateTime><udt:DateTimeString format="102">{{d102 .Inv.IssueDate}}</udt:DateTimeString></ram:IssueDateTime>
    {{- if .Inv.Reason}}
    <ram:IncludedNote><ram:Content>{{esc .Inv.Reason}}</ram:Content></ram:IncludedNote>{{end}}
  </rsm:ExchangedDocument>
  <rsm:SupplyChainTradeTransaction>
{{- range .Inv.Lines}}
    <ram:IncludedSupplyChainTradeLineItem>
      <ram:AssociatedDocumentLineDocument><ram:LineID>{{.ID}}</ram:LineID></ram:AssociatedDocumentLineDocument>
      <ram:SpecifiedTradeProduct><ram:Name>{{esc .Name}}</ram:Name></ram:SpecifiedTradeProduct>
      <ram:SpecifiedLineTradeAgreement>
        <ram:NetPriceProductTradePrice><ram:ChargeAmount>{{qty .UnitPrice}}</ram:ChargeAmount></ram:NetPriceProductTradePrice>
      </ram:SpecifiedLineTradeAgreement>
      <ram:SpecifiedLineTradeDelivery><ram:BilledQuantity unitCode="{{.UnitCode}}">{{qty .Quantity}}</ram:BilledQuantity></ram:SpecifiedLineTradeDelivery>
      <ram:SpecifiedLineTradeSettlement>
        <ram:ApplicableTradeTax>
          <ram:TypeCode>VAT</ram:TypeCode>
          <ram:CategoryCode>{{.TaxCategory}}</ram:CategoryCode>
          <ram:RateApplicablePercent>{{qty .TaxRate}}</ram:RateApplicablePercent>
        </ram:ApplicableTradeTax>
        <ram:SpecifiedTradeSettlementLineMonetarySummation><ram:LineTotalAmount>{{money .NetAmount}}</ram:LineTotalAmount></ram:SpecifiedTradeSettlementLineMonetarySummation>
      </ram:SpecifiedLineTradeSettlement>
    </ram:IncludedSupplyChainTradeLineItem>
{{- end}}
    <ram:ApplicableHeaderTradeAgreement>
      <ram:BuyerReference>{{if .Inv.BuyerReference}}{{esc .Inv.BuyerReference}}{{else}}{{esc .Inv.Number}}{{end}}</ram:BuyerReference>
      <ram:SellerTradeParty>{{with .Inv.Seller}}` + ciiParty + `{{end}}
      </ram:SellerTradeParty>
      <ram:BuyerTradeParty>{{with .Inv.Buyer}}` + ciiParty + `{{end}}
      </ram:BuyerTradeParty>
    </ram:ApplicableHeaderTradeAgreement>
    <ram:ApplicableHeaderTradeDelivery/>
    <ram:ApplicableHeaderTradeSettlement>
      <ram:InvoiceCurrencyCode>{{.Inv.Currency}}</ram:InvoiceCurrencyCode>
      {{- if .Inv.Seller.IBAN}}
      <ram:SpecifiedTradeSettlementPaymentMeans>
        <ram:TypeCode>58</ram:TypeCode>
        <ram:PayeePartyCreditorFinancialAccount><ram:IBANID>{{esc .Inv.Seller.IBAN}}</ram:IBANID></ram:PayeePartyCreditorFinancialAccount>
      </ram:SpecifiedTradeSettlementPaymentMeans>{{end}}
{{- range .Inv.TaxGroups}}
      <ram:ApplicableTradeTax>
        <ram:CalculatedAmount>{{money .Tax}}</ram:CalculatedAmount>
        <ram:TypeCode>VAT</ram:TypeCode>
        {{- if .Exemption}}
        <ram:ExemptionReason>{{esc .Exemption}}</ram:ExemptionReason>{{end}}
        <ram:BasisAmount>{{money .Taxable}}</ram:BasisAmount>
        <ram:CategoryCode>{{.Category}}</ram:CategoryCode>
        <ram:RateApplicablePercent>{{qty .Rate}}</ram:RateApplicablePercent>
      </ram:ApplicableTradeTax>
{{- end}}
      <ram:BillingSpecifiedPeriod>
        <ram:StartDateTime><udt:DateTimeString format="102">{{d102 .Inv.PeriodStart}}</udt:DateTimeString></ram:StartDateTime>
        <ram:EndDateTime><udt:DateTimeString format="102">{{d102 .Inv.PeriodEnd}}</udt:DateTimeString></ram:EndDateTime>
      </ram:BillingSpecifiedPeriod>
      {{- if not .Credit}}
      <ram:SpecifiedTradePaymentTerms>
        <ram:DueDateDateTime><udt:DateTimeString format="102">{{d102 .Inv.DueDate}}</udt:DateTimeString></ram:DueDateDateTime>
      </ram:SpecifiedTradePaymentTerms>{{end}}
      <ram:SpecifiedTradeSettlementHeaderMonetarySummation>
        <ram:LineTotalAmount>{{money .Inv.Net}}</ram:LineTotalAmount>
        <ram:TaxBasisTotalAmount>{{money .Inv.Net}}</ram:TaxBasisTotalAmount>
        <ram:TaxTotalAmount currencyID="{{.Inv.Currency}}">{{money .Inv.Tax}}</ram:TaxTotalAmount>
        <ram:GrandTotalAmount>{{money .Inv.Gross}}</ram:GrandTotalAmount>
        {{- if .Inv.Prepaid.IsPositive}}
        <ram:TotalPrepaidAmount>{{money .Inv.Prepaid}}</ram:TotalPrepaidAmount>{{end}}
        <ram:DuePayableAmount>{{money .Inv.Payable}}</ram:DuePayableAmount>
      </ram:SpecifiedTradeSettlementHeaderMonetarySummation>
      {{- if .Credit}}
      <ram:InvoiceReferencedDocument><ram:IssuerAssignedID>{{esc .Inv.OriginalNumber}}</ram:IssuerAssignedID></ram:InvoiceReferencedDocument>{{end}}
    </ram:ApplicableHeaderTradeSettlement>
  </rsm:SupplyChainTradeTransaction>
</rsm:CrossIndustryInvoice>
`))

func (ciiTemplate) Render(inv Invoice) ([]byte, error) {
	credit := inv.Kind == KindCreditNote
	code := "380"
	if credit {
		code = "381"
	}
	var b bytes.Buffer
	if err := ciiTmpl.Execute(&b, map[string]any{"Inv": inv, "TypeCode": code, "Credit": credit}); err != nil {
		return nil, fmt.Errorf("render cii: %w", err)
	}
	return b.Bytes(), nil
}
