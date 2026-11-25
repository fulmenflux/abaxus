# EU invoice formats

**Edition:** open source.

An issued invoice is rendered through one canonical model (EN 16931 terms) into a format: `GET /v1/invoices/{id}/render?template=…`. List formats with `GET /v1/invoice-templates`.

| Format | Id | Status |
|---|---|---|
| Peppol BIS Billing 3.0 (UBL 2.1) | `ubl-peppol-bis3` | available |
| XRechnung 3.0 (UBL) | `xrechnung-ubl` | available |
| Printable copy | `html` | available |
| Factur-X / ZUGFeRD, CII, FatturaPA, KSeF | | planned |

## Data it needs

- **Seller:** the setting `organization/seller` (UI: Settings, Invoicing): name, VAT id, address, country, email, VAT rate, payment terms; IBAN, contact and phone for XRechnung.
- **Customer:** the customer's metadata keys `street`, `city`, `postal_code`, `country` (ISO 2 letters), `email`, optional `vat_id`, `phone`, `contact_name`, `buyer_reference`.
- If something is missing the answer is **422 `INVOICE_INCOMPLETE` with the list of missing fields**. No file is produced.

## Numbers and amounts

- The legal number `INV-000001…` is assigned **when the invoice is issued**, from one series per project, in the issuing transaction under the counter row's lock: no gaps, never reused. A repeated idempotency key uses no number. Invoices issued before this existed were numbered once, in issue order, by the migration.
- Lines are rounded to 2 decimals one by one; net is their sum; VAT is `round(net × rate)`. This can differ from the invoice's stored total by a few cents of rounding.
- One VAT rate for the whole invoice. A 0% rate needs an exemption reason (category E). Reverse charge, per-line rates and other categories are not modelled.

## Limits: read before sending to an authority

The XML follows the Peppol BIS and XRechnung structure and is covered by structural tests. **It has not been run through the official Schematron validators.** Validate before production. No transmission (Peppol access point, KoSIT, SdI, KSeF) is included. Credit notes are not implemented: correcting an invoice by credit note (the legal route) is still to do.
