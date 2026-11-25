# Moving a project between instances

**Edition:** open source, and the format Cloud imports.

`GET /v1/export` (or `abaxus-cli export --project ID -o file`) writes the project as NDJSON: a header, one record per line, and a footer with counts and a SHA-256 of everything before it. `abaxus-cli import --project ID -f file [--dry-run]` loads it. Import is a CLI command because a bundle can be far larger than an API request may be.

## Included

Metrics; every plan version and its entitlements; customers; subscriptions and amendments; **every event** with its source and id; budgets and the alerts already sent; wallet ledgers; issued invoices with numbers and the counter.

## Left out on purpose

Payment methods and tokens (encrypted with the source instance's key), API keys, webhook endpoints and secrets, SQL source connection strings, the audit log, customer logos.

## Guarantees

- The reader refuses a damaged file (checksum), a truncated one (no footer), a wrong count, and a bundle from a newer format version.
- Import is **one transaction**: all or nothing. `--dry-run` runs everything, runs four checks and rolls back.
- Safe to run twice: existing rows are kept. Events go through the live write path, so each is counted once and a re-send is a duplicate; an id that exists with different content aborts the import.
- No side effects: no webhook, email, charge or budget alert. Alerts already sent travel with the budgets.
- Checks: every record accounted for; every subscription's plan version present; invoice counter ahead of the highest number; wallet balances equal the ledger.

## Limits

The target project must exist. Rows that exist in the target are kept, not merged. Metric keys and customer ids are unique across an instance today, so importing into the same instance collides on them. The export is a snapshot; events arriving later need a second export. HTTP export is cut by the server's write timeout on very large projects: use the CLI.
