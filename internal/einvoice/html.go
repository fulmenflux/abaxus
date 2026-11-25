package einvoice

import (
	"bytes"
	"fmt"
	"html/template"
	"time"
)

// htmlTemplate is a printable copy. It is a human document, not a legal
// e-invoice: it needs only a number and lines, so it works before the
// seller's and buyer's legal details are complete.
type htmlTemplate struct{}

func (htmlTemplate) ID() string          { return "html" }
func (htmlTemplate) Name() string        { return "Printable copy (HTML)" }
func (htmlTemplate) ContentType() string { return "text/html; charset=utf-8" }

func (htmlTemplate) Validate(_ Invoice, found Problems) []Problem { return found.Base }

var htmlTmpl = template.Must(template.New("html").Funcs(template.FuncMap{
	"date":  func(t time.Time) string { return t.Format("2 Jan 2006") },
	"money": func(d interface{ StringFixed(int32) string }) string { return d.StringFixed(2) },
	"qty":   func(d interface{ String() string }) string { return d.String() },
}).Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Invoice {{.Number}}</title>
<style>
 body{font:14px/1.5 system-ui,sans-serif;color:#111;max-width:760px;margin:40px auto;padding:0 20px}
 h1{font-size:22px;margin:0 0 4px} .muted{color:#555} table{width:100%;border-collapse:collapse;margin-top:24px}
 th,td{padding:8px 6px;border-bottom:1px solid #ddd;text-align:left} th{font-size:12px;color:#555}
 td.n,th.n{text-align:right;font-variant-numeric:tabular-nums} .parties{display:flex;gap:48px;margin-top:24px}
 .totals{margin-left:auto;width:260px;margin-top:16px} .totals div{display:flex;justify-content:space-between;padding:3px 0}
 .totals .due{font-weight:700;border-top:2px solid #111;margin-top:6px;padding-top:8px}
</style></head><body>
<h1>Invoice {{.Number}}</h1>
<div class="muted">Issued {{date .IssueDate}} · Due {{date .DueDate}} · Period {{date .PeriodStart}} to {{date .PeriodEnd}}</div>
<div class="parties">
 <div><strong>{{.Seller.Name}}</strong><br>{{.Seller.Street}}<br>{{.Seller.PostalCode}} {{.Seller.City}} {{.Seller.Country}}{{if .Seller.VATID}}<br>VAT {{.Seller.VATID}}{{end}}</div>
 <div><strong>{{.Buyer.Name}}</strong><br>{{.Buyer.Street}}<br>{{.Buyer.PostalCode}} {{.Buyer.City}} {{.Buyer.Country}}{{if .Buyer.VATID}}<br>VAT {{.Buyer.VATID}}{{end}}</div>
</div>
<table><thead><tr><th>Item</th><th class="n">Quantity</th><th class="n">Unit price</th><th class="n">Net ({{.Currency}})</th></tr></thead><tbody>
{{range .Lines}}<tr><td>{{.Name}}</td><td class="n">{{qty .Quantity}}</td><td class="n">{{qty .UnitPrice}}</td><td class="n">{{money .NetAmount}}</td></tr>
{{end}}</tbody></table>
<div class="totals">
 <div><span>Net</span><span>{{money .Net}}</span></div>
 <div><span>VAT {{qty .TaxRate}}%</span><span>{{money .Tax}}</span></div>
 <div class="due"><span>Total {{.Currency}}</span><span>{{money .Gross}}</span></div>
</div>
{{if .ExemptionNote}}<p class="muted">VAT: {{.ExemptionNote}}</p>{{end}}
{{if .Seller.IBAN}}<p class="muted">Pay to IBAN {{.Seller.IBAN}}</p>{{end}}
</body></html>
`))

func (htmlTemplate) Render(inv Invoice) ([]byte, error) {
	var b bytes.Buffer
	if err := htmlTmpl.Execute(&b, inv); err != nil {
		return nil, fmt.Errorf("render html: %w", err)
	}
	return b.Bytes(), nil
}
