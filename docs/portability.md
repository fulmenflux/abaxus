# Moving a project between instances

**Edition:** open source, and the format Cloud imports.

`GET /v1/export` (or `abaxus-cli export --project ID -o file`) writes the project as NDJSON: a header, one record per line, and a footer with counts and a SHA-256 of everything before it.

Import: `POST /v1/import[?dry_run=true]` with the bundle as the body, into the caller's project (`X-Project-ID` with the master key, or the key's own; it must exist), or `abaxus-cli import --project ID -f file [--dry-run]` with database access. The HTTP body streams and has its own limit, `server.max_import_mb` (`MAX_IMPORT_MB`, default 512); every other endpoint keeps its 5 MB limit (413 beyond it, also for chunked bodies), and an unauthenticated upload is refused before its body is read. A 12 MB bundle of 40,000 events imports in one request.

## Included

Metrics; every plan version and its entitlements; customers; subscriptions and amendments; **every event** with its source and id; budgets and the alerts already sent; wallet ledgers; issued invoices and credit notes with their numbers; the numbering counters.

## Left out on purpose

Payment methods and tokens (encrypted with the source instance's key), API keys, webhook endpoints and secrets, SQL source connection strings, the audit log, customer logos.

## Guarantees

- The reader refuses a damaged file (checksum), a truncated one (no footer), a wrong count, and a bundle from a newer format version.
- Import is **one transaction**: all or nothing. `--dry-run` runs everything, runs four checks and rolls back.
- Safe to run twice: existing rows are kept. Events go through the live write path, so each is counted once and a re-send is a duplicate; an id that exists with different content aborts the import.
- No side effects: no webhook, email, charge or budget alert. Alerts already sent travel with the budgets.
- Checks: every record accounted for; **no record belongs to another project of this instance**; every subscription's plan version present; invoice counter ahead of the highest number; wallet balances equal the ledger.

## Limits

The target project must exist. Rows that exist in the target project are kept, not merged. **Metric keys, customer ids, plan ids and invoice ids are unique across an instance** (not per project), so a bundle cannot be imported into a second project of the same instance when any of them already exists there: the import fails, lists what clashes and imports nothing (before this check such rows would have been counted as "already there"). Import into a different instance. Event `seq` values are new on import (an internal ordering key, not part of an event's identity). The export is a snapshot; events arriving later need a second export. HTTP export is cut by the server's write timeout on very large projects: use the CLI.
