# tap-embat

Hotglue Singer tap for extracting Embat bank-feed data. Reads the public API;
does not create transactions, change reconciliation, or acknowledge records as synced.

## Streams

| Stream | Endpoint | Primary key | Replication |
| --- | --- | --- | --- |
| `companies` | `GET /companies` | `id` | Full table |
| `products` | `GET /products/{companyId}` | `companyId`, `id` | Full table |
| `transactions` | `GET /transactions/{companyId}` | `companyId`, `id` | Incremental on `updatedAt`, per company |
| `balances` | `GET /balances/{companyId}` | `companyId`, `id` | Full table |

Companies supply the scope for the three child streams. Products include visible,
active accounts, credit lines, cards, and wallets, with bank identifiers, currency,
and current balance fields. Transactions preserve signed native amounts, dates,
status, reference, description, running balance, and product relationships.
Balances are end-of-day snapshots in the product's currency. Accounting/group
currency amounts are retained separately; the tap does not convert currencies.
Schemas follow Embat's public OpenAPI specification and preserve nested objects.

Transactions use an inclusive `startUpdatedAt` bookmark and a fixed exclusive
`endUpdatedAt` for each company's paginated read. Ordering is not assumed. Equal
bookmark timestamps are replayed, so downstream consumers must upsert by the
composite primary key. `start_date` filters **update time**, not booking date.

Balances have no update-time filter. Each run rereads all available daily history
to capture corrections; omitting date bounds avoids the API's 90-day restriction
on explicitly bounded requests. Products and companies are also reread each run.
Transactions and balances paginate with `nextPageToken`, retaining query filters.

The API excludes transactions for hidden/deleted products and does not provide
deletion tombstones here. The tap does not detect historical removals. Transaction
`status` is preserved: `BOOKED` = confirmed, `PENDING` = unsettled, null = unknown.
Deciding which statuses to post, mapping accounts, and deduplicating Rillet bank
feed entries belong in the downstream ETL/target, not this extractor.

## Installation

Use Python 3.10, matching the Hotglue SDK runtime:

```bash
uv venv --python 3.10 --seed .venv
uv pip install --python .venv/bin/python -e .
```

## Authentication and configuration

Create and activate a dedicated Embat service user with access to the intended
companies and **MFA disabled**. The API's email/password token flow does not
support MFA. The tap exchanges credentials at `POST /authentication/token`, shares
the resulting token across streams, and renews after 55 minutes (tokens last
60 minutes). Tokens are kept in memory, not Singer state or config files.

| Setting | Required | Default | Meaning |
| --- | --- | --- | --- |
| `email` | Yes | — | Activated service-user email |
| `password` | Yes | — | Service-user password |
| `company_ids` | No | All accessible | Array of company IDs to extract; inaccessible IDs fail the sync |
| `start_date` | No | All history | Initial transaction `updatedAt` lower bound, ISO 8601 |
| `page_size` | No | `500` | Transactions/balances records per page, 1–2000 |
| `api_url` | No | `https://api.embat.io` | HTTPS API host |

Set `TAP_EMBAT_EMAIL` and `TAP_EMBAT_PASSWORD` using your secret manager or process
environment. Optional environment settings are shown in `.env.example`;
`TAP_EMBAT_COMPANY_IDS` is comma-separated, without JSON brackets.
Do not commit credentials, catalogs, extracted records, or state.
For numeric options such as `page_size`, use JSON config (for example
`{"page_size": 100}`) alongside `--config=ENV`, or Meltano's typed settings.

## Usage

From this directory, discover without making an API request:

```bash
mkdir -p .secrets
.venv/bin/tap-embat --config=ENV --discover > .secrets/catalog.json
```

Select the required streams/fields in the catalog using Singer tooling or
Hotglue. Then extract, optionally supplying state from a previously successful run:

```bash
.venv/bin/tap-embat --config=ENV --catalog .secrets/catalog-selected.json > .secrets/data.singer
.venv/bin/tap-embat --config=ENV --catalog .secrets/catalog-selected.json --state .secrets/state.json
```

Save the last **STATE message's `value` object**, not the whole message, as the
next run's `state.json`. For production pipelines let the Singer target/orchestrator
persist state only after successful ingestion. A `meltano.yml` is also supplied.

HTTP 429 and transient 5xx errors retry up to four times, respecting `Retry-After`
and using exponential backoff with jitter otherwise. Authentication failures
stop with a sanitized error; secrets and token response bodies are not logged.

## Development

```bash
uv pip install --python .venv/bin/python -e . pytest responses ruff
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
```

Tests cover network-free discovery, company-scoped pagination and incremental
state, inclusive timestamp replay, token renewal, company selection, auth failure,
and bounded transient-error retries. Sandbox acceptance also requires a real sync
and downstream Parquet validation; credentials and resulting records stay local.

API reference: <https://docs.embat.io/public-api/api-endpoints/transactions>.

MIT license; see `LICENSE`.
