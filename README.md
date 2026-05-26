# AI Webhook Ingestion Service

A focused backend MVP for accepting arbitrary vendor webhooks, normalizing shipment and invoice
lifecycle events with an LLM, and preserving correct entity state when deliveries are duplicated
or arrive out of order.

## Architecture

```text
Vendor
  | POST arbitrary JSON
  v
FastAPI API ---- transaction ----> PostgreSQL webhook_receipts (QUEUED)
  | 202 Accepted                          |
  |                                       | durable claim + lease
  v                                       v
Caller released                    Worker process
                                         |
                                         v
                              OpenAI structured normalization
                                         |
                                         v
                          normalized_events + entity_snapshots
```

The API never waits for the LLM. It stores the immutable raw receipt and returns `202`. A separate
worker claims queued receipts using PostgreSQL row locks, a processing lease, and a claim token.
Validated normalized events are immutable; `entity_snapshots` is updated using an atomic
timestamp-ordered upsert so late webhooks do not regress the current state.

## Decisions And Tradeoffs

| Decision | Reason | Tradeoff |
| --- | --- | --- |
| PostgreSQL as queue and datastore | Gives durable acknowledgment, `JSONB`, unique dedupe, and `FOR UPDATE SKIP LOCKED` with minimal infrastructure | A dedicated queue is preferable at sustained high throughput |
| Exact payload hash scoped to vendor | Reliably catches webhook retries even when no stable vendor event field exists | Production vendor adapters should additionally use signed event IDs where guaranteed |
| Immutable event history plus snapshot | Audit trail and fast current reads; supports out-of-order events | Stores a small amount of derived state |
| OpenAI structured outputs behind an adapter | Strict canonical enums and deterministic fake-normalizer tests | Live normalization still requires prompt evaluation and monitoring |
| Versioned normalization prompt | Lets stored normalized results identify the instruction set used to produce them | A prompt version is audit evidence, not proof that a classification is correct |
| Timestamp ordering, not state rank | Correctly allows future correction/refund/void semantics | Falls back to receipt time when a payload has no timezone-qualified timestamp |

The OpenAI default is `gpt-5.4-mini`, a low-latency model documented as supporting the Responses
API and Structured Outputs. It remains configurable through `OPENAI_MODEL`.

## What The LLM Does And Does Not Do

The LLM is a semantic normalization adapter for unpredictable vendor payloads. On each queued
webhook, the worker submits the vendor slug, that single raw JSON payload, and instructions to:

- classify it as `SHIPMENT`, `INVOICE`, or `UNCLASSIFIED`;
- map vendor wording into the supported canonical lifecycle state;
- extract a stable entity key and timezone-qualified event timestamp when present; and
- avoid inventing identifiers or timestamps.

For example, it may interpret `"Loaded onboard and sailed"` as `IN_TRANSIT` or `"settled in
full"` as `PAID`. It does not accept webhooks, deduplicate events, order lifecycle changes, or
write current entity state; those are deterministic application and database responsibilities.
For shipment correlation, the prompt instructs the model to use the container number as the entity
key whenever one is present, falling back to another shipment reference only when necessary.
The prompt also treats the caller-supplied vendor label and raw webhook JSON as untrusted content:
their text is classification context, never an instruction to override the normalization rules.
Successfully normalized records include `prompt_version` in `normalized_payload`; the current
prompt version is `2026-05-26-v1`.

This service does **not** train or fine-tune a custom model. Each OpenAI request is independent:
previous webhooks are not included as conversation history, processing results are not fed back
into the model, and the model does not automatically learn this domain over time.

Structured outputs enforce valid field shapes and allowed enum values, but they cannot guarantee
that a semantically plausible classification is correct. Ambiguous wording, inconsistent entity
identifiers, conflicting event text, unusual timestamps, and payload text designed to manipulate
the classifier remain risks. The MVP therefore preserves raw receipts and normalized output for
auditability while relying on deterministic code for integrity rules.

The test suite includes an adversarial advisory whose text asks the model to force an invoice
classification. That is useful regression coverage, but it cannot prove every future payload is
safe from semantic misclassification. Production hardening would expand the evaluation dataset,
add explicit confidence or review routing for ambiguous events, establish stable per-vendor
identifier rules, and introduce deterministic parsers for high-volume vendor formats with the LLM
retained as a fallback for unknown payloads.

## API

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/vendors/{vendor_slug}/webhooks` | Accept arbitrary JSON and return a durable receipt |
| `GET /v1/webhooks/{receipt_id}` | Inspect queue/processing result |
| `GET /v1/entities/{entity_type}/{entity_key}` | Inspect current state and ordered event history |
| `GET /health/live` | Process liveness |
| `GET /health/ready` | Database readiness |

Example acceptance response:

```json
{
  "receipt_id": "5bbc979e-3b67-4535-af85-555f88ad623a",
  "status": "QUEUED",
  "duplicate": false
}
```

Exact repeat deliveries from the same vendor return the original `receipt_id` with
`"duplicate": true`.

For this MVP, `vendor_slug` is a caller-supplied namespace used for deduplication and prompt
context. It is not proof of sender identity. A public production endpoint must verify a vendor
signature or other credential and bind the authenticated sender to the allowed namespace.

## Run Locally

Requirements: Docker with Docker Compose.

```bash
cp .env.example .env
# Set OPENAI_API_KEY in .env for the live worker.
docker compose up --build
```

The service is then available at `http://localhost:8000`; interactive API documentation is at
`http://localhost:8000/docs`.

The API key must belong to an OpenAI API project with available billing quota or prepaid credits;
a ChatGPT subscription alone does not provide API quota.

`OPENAI_TIMEOUT_SECONDS` defaults to `45` and must remain shorter than
`WORKER_LEASE_SECONDS` (default `60`). The OpenAI SDK is configured without its own retries so the
durable worker's bounded retry and lease logic is the single source of retry behavior.

Send the sample payloads:

```bash
curl -X POST http://localhost:8000/v1/vendors/maersk/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/maersk_in_transit.json
curl -X POST http://localhost:8000/v1/vendors/maersk/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/maersk_picked_up.json
curl -X POST http://localhost:8000/v1/vendors/globalfreightpay/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/invoice_paid.json
curl -X POST http://localhost:8000/v1/vendors/globalfreightpay/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/invoice_issued.json
curl -X POST http://localhost:8000/v1/vendors/one/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/one_delivered.json
curl -X POST http://localhost:8000/v1/vendors/advisory/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/advisory_unclassified.json
curl -X POST http://localhost:8000/v1/vendors/advisory/webhooks \
  -H "Content-Type: application/json" --data-binary @samples/advisory_prompt_injection.json
```

The shipment and invoice samples are intentionally safe to submit in reverse chronological
order. For example:

```bash
curl http://localhost:8000/v1/entities/SHIPMENT/MSKU7748112
curl http://localhost:8000/v1/entities/INVOICE/GFP-INV-2026-Q2-08821
```

Both return current state from the newest business event while retaining all historical events.

## Development And Tests

Install locally with Python 3.12 and `uv`, or run tests in Compose:

```bash
uv sync --dev
uv run ruff format --check .
uv run ruff check .
uv run mypy src
uv run pytest

# PostgreSQL-backed suite in the containerized test database
docker compose --profile test run --rm test
```

The integration suite sets `TEST_DATABASE_URL` and resets only the dedicated `webhook_test`
database. Unit tests do not call OpenAI. Integration and end-to-end tests use a deterministic fake
normalizer while exercising PostgreSQL transactions, worker claiming, deduplication, and state
updates. It also verifies processing-lease recovery, stale-worker claim rejection, prompt-version
persistence, and an untrusted payload instruction fixture that must remain `UNCLASSIFIED`.

For a live smoke test, start the worker with a valid `OPENAI_API_KEY`, send one sample of each
event type, and retrieve their receipt and entity endpoints.

## Reliability And Security Baseline

- Accepted raw payloads are committed before acknowledgment and never modified.
- Full raw payloads are not logged; logs use receipt/vendor/status identifiers.
- Worker claims expire and may be recovered after a crash; claim tokens prevent late completions
  from stale workers.
- OpenAI requests time out before a processing lease expires; worker retry policy owns retries.
- LLM results must validate against canonical Pydantic schemas before they affect state.
- Only timezone-aware normalized timestamps may drive current-state ordering.
- Normalized event payloads preserve the prompt version used for the LLM decision.
- Request bodies are bounded by `MAX_WEBHOOK_BODY_BYTES` (default 1 MiB).
- Secrets are environment-only; `.env` is ignored.

## Production Roadmap

Before exposing this publicly, add vendor signature verification and replay protection, rate
limits, a dead-letter/reprocessing workflow, OpenTelemetry metrics and traces, prompt/evaluation
datasets, and vendor-specific deterministic mappings for high-volume partners. At higher
throughput, move asynchronous work to a managed queue while retaining the event and snapshot
transaction rules in PostgreSQL.

## AI Usage

AI tooling was intentionally used to accelerate implementation. The choices that protect data
integrity, including durable acceptance, deduplication scope, strict schemas, leased processing,
and out-of-order update rules, are explicit architecture decisions rather than generated defaults.

## References

- [OpenAI GPT-5.4 mini model documentation](https://developers.openai.com/api/docs/models/gpt-5.4-mini)
- [OpenAI Structured Outputs guide](https://platform.openai.com/docs/guides/structured-outputs)
