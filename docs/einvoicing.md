# EU invoice formats

**Edition:** open source.

An issued invoice is rendered through one canonical model (EN 16931 terms) into a format: `GET /v1/invoices/{id}/render?template=…`. List formats with `GET /v1/invoice-templates`.

| Format | Id | Status |
|---|---|---|
| Peppol BIS Billing 3.0 (UBL 2.1) | `ubl-peppol-bis3` | available |
| XRechnung 3.0 (UBL) | `xrechnung-ubl` | available |
| UN/CEFACT CII, EN 16931 profile | `cii-en16931` | available |
| Printable copy | `html` | available |
| Factur-X / ZUGFeRD (PDF/A-3) | `facturx` | planned: the CII XML it carries is `cii-en16931`; the PDF/A-3 container is not built |
| FatturaPA, KSeF | | planned: national formats with data this model does not hold |

## Data it needs

- **Seller:** the setting `organization/seller` (UI: Settings, Invoicing): name, VAT id, address, country, email, VAT rate, payment terms; IBAN, contact and phone for XRechnung.
- **Customer:** the customer's metadata keys `street`, `city`, `postal_code`, `country` (ISO 2 letters), `email`, optional `vat_id`, `phone`, `contact_name`, `buyer_reference`.
- If something is missing the answer is **422 `INVOICE_INCOMPLETE` with the list of missing fields**. No file is produced.

## Numbers and amounts

- The legal number `INV-000001…` is assigned **when the invoice is issued**, from one series per project, in the issuing transaction under the counter row's lock: no gaps, never reused. A repeated idempotency key uses no number. Invoices issued before this existed were numbered once, in issue order, by the migration.
- Lines are rounded to 2 decimals one by one; net is their sum; VAT is `round(net × rate)`. This can differ from the invoice's stored total by a few cents of rounding.
- **VAT per line.** A charge may carry `tax_rate` (plan manifest or plan JSON); a charge without one uses the seller's default rate. Lines are grouped by category and rate, each group gets its own tax subtotal, and the VAT is the sum of the groups. A 0% line is category E and needs the exemption reason from the seller settings. Reverse charge (AE), intra-EU (K), export (G) and other categories are not modelled.
- **Prepaid credit** used to pay the invoice appears as the prepaid amount, and the payable amount is gross minus it.

## Credit notes

An issued invoice is never edited or reused. `POST /v1/invoices/{id}/credit-notes` with `{"reason": "…"}` credits the whole invoice line by line; with `"amount"` it credits that much (net of VAT) as one line at the seller's default rate. Each credit note gets its own gapless number `CN-000001…` (series `credit_note`) and names the invoice. The invoice row is locked while it is created, so concurrent credit notes cannot together credit more than the invoice, and the credit notes of an invoice have no gaps in their numbers. When an invoice is fully credited its status becomes `void`; its number is never reused. Render with `GET /v1/credit-notes/{id}/render?template=…` (UBL CreditNote type 381, CII type 381). **A credit note moves no money:** refunding the customer is separate.

## Limits: read before sending to an authority

The XML follows the Peppol BIS, XRechnung and CII structure and is covered by structural tests (well-formedness, element order, amounts). **It has not been run through the official validators (the KoSIT validator with the XRechnung configuration, Peppol Schematron).** Validate before production: `EINVOICE_SAMPLES_DIR=out go test ./internal/einvoice -run TestWriteSamples` writes sample files for that. Nothing is transmitted to a customer, a Peppol access point or an authority.
