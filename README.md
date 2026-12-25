# Topup Engine

Topup Engine is a Go backend for a game-voucher top-up shop. A player orders a voucher, pays through a payment processor, and receives a code from a voucher supplier. It is built to survive real-world failures: duplicate requests, duplicate or out-of-order webhooks, crashes mid-flow and flaky providers. The API writes the order, its idempotency record and an outbox event in one Postgres transaction. Worker processes drive each order through its state machine by calling the providers through an egress gateway with timeouts, retries, a circuit breaker, a rate limit and redacted logs. Every step is traced and measured with OpenTelemetry and shown in Grafana. The processor and supplier here are local fakes with fault injection; the catalog holds fictional games only.

## Architecture

```
                 POST /orders, GET /orders/{id}
  client ──────────────────────────────────────▶ api ───────────────┐
                                                  ▲                 │ order + idempotency key
  fakeprocessor ── signed webhook ────────────────┘                 │ + outbox event, one tx
        ▲                                                           ▼
        │                                                       postgres
        │                                                           ▲
        │                                    claims outbox events   │
        │                                    (FOR UPDATE SKIP LOCKED)
        │                                                           │
        │       egress gateway: timeout, retry,                 worker(s)
        └────── breaker, rate limit, redacted logs ◀────────────────┘
                        │
                        ▼
                  fakesupplier

  api, worker ── traces (OTLP) ──▶ Tempo ─┐
              ── logs (OTLP) ────▶ Loki ──┼──▶ Grafana
              ◀── scrape /metrics ─ Prometheus ─┘
  (the fakes have no OpenTelemetry)
```

## Order states

```
pending ──▶ paid ──▶ fulfilling ──▶ delivered
   │                     │
   ▼                     ▼
payment_failed       refunding ──▶ refunded
```

A database trigger rejects any status change outside these six. Every status update in Go is also a compare-and-set on the current status, so a stale update changes nothing.

## Failure scenarios it survives

| Scenario | Mechanism | Test that proves it |
|---|---|---|
| Duplicate payment webhook (same event ID twice) | `processed_webhooks` row with the event ID, inserted in the same transaction as the status change; a repeat returns 200 and changes nothing | `TestWebhookDuplicateIsNoop` (internal/payment), `TestDuplicateWebhooksSingleDelivery` (e2e) |
| Out-of-order webhook (`payment.failed` after `payment.succeeded`) | Webhooks only move an order out of `pending` (compare-and-set on the current status); a stale one is ignored with 200 | `TestWebhookFailedAfterSucceededIsNoop` (internal/payment) |
| Worker crash after the supplier issued a voucher, before the DB commit | The outbox lease expires and the event is redelivered; the supplier call reuses the same idempotency key, so the same voucher comes back | `TestCrashAfterVoucherIssuedResumes` (internal/fulfillment) |
| Worker crash or DB error after the processor created the payment, before the payment ID was saved | The `payment.succeeded` webhook stores the processor's payment ID in the transaction that moves the order to `paid`; a redelivered `order.created` on a `paid` order with no payment ID saves it under the same idempotency key, so no second payment is made. A refund with no payment ID retries, then dead-letters | `TestSetPaymentFailedThenWebhookStoresPaymentID`, `TestOrderCreatedRedeliveryOnPaidOrderSetsPayment`, `TestRefundRequestedNoPaymentIDErrors` (internal/payment) |
| Slow event in a batch outlives the claim-time lease | Each event's lease is renewed just before it runs (lost lease: skipped), and its handler times out before the lease ends, so another relay cannot run it at the same time | `TestSlowEventDoesNotExpireLaterLeaseInBatch`, `TestLostLeaseSkipsEvent` (internal/outbox) |
| Two concurrent identical `POST /orders` (double-click) | Idempotency key row inserted inside the order transaction; the second request blocks on it, then replays the stored response | `TestCreateOrderConcurrentDoubleClick` (internal/order), `TestConcurrentSameKeyRunsFnOnce` (internal/idempotency), `TestDoubleSubmitOneOrder` (e2e) |
| Same `Idempotency-Key` with a different body | Stored request hash differs: 422, nothing created | `TestCreateOrderKeyReused` (internal/order), `TestDifferentHashRejected` (internal/idempotency) |
| Forged or stale webhook signature | HMAC-SHA256 over timestamp and body, constant-time compare, 5-minute window: 401, nothing changed | `TestWebhookBadSignature401`, `TestWebhookStaleTimestamp401` (internal/payment) |
| Provider keeps failing | Circuit breaker opens after 5 consecutive failures, fails fast for 15s, then half-opens | `TestBreakerOpensAndFailsFast`, `TestBreakerHalfOpenRecovers` (internal/egress) |
| Event keeps failing (dead-letter) | Exponential backoff; after `MaxAttempts` the event is marked dead and counted in `outbox_dead_total`. A failing fulfillment refunds on its final attempt | `TestEventDeadAfterMaxAttempts` (internal/outbox), `TestPaidFinalAttemptRefunds` (internal/fulfillment), `TestSupplierDownRefunds` (e2e) |

## Quickstart

Needs Docker with the standalone `docker-compose` and Go 1.27+.

```sh
cp .env.example .env && make up
```

`make up` also creates `.env` from the example when it is missing. Change `PROCESSOR_WEBHOOK_SECRET` before running anywhere shared. All host ports bind to 127.0.0.1.

```sh
curl -s -X POST localhost:8080/orders \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $(uuidgen)" \
  -d '{"product_id":"starlight-60-gems","player_id":"player42"}'
curl -s localhost:8080/orders/<id>
```

Products: `starlight-60-gems`, `starlight-300-gems`, `ironvale-1000-coins`.

Tests:

```sh
make test   # unit and integration tests; DB tests use the compose Postgres (or TEST_DATABASE_URL)
make e2e    # rebuilds the stack with docker-compose.e2e.yml, then runs e2e/ against it
make up     # afterwards: restore the default worker settings
```

`make e2e` runs the worker with `OUTBOX_MAX_ATTEMPTS=3` so a supplier outage refunds within the test timeout. At the default of 8 attempts it takes about 2 to 2.5 minutes.

## Demo faults

Each fake has `POST /admin/faults`. The JSON body merges onto the current values, so omitted fields are kept, and an empty body returns the current values. The admin route bypasses the faults, so healing always works.

```sh
make fault-supplier    # supplier answers 503 on every call
make heal-supplier     # back to 0 errors

# Fields on both fakes: error_rate, slow_rate (0..1), latency_ms, slow_ms
curl -X POST localhost:9002/admin/faults -d '{"slow_rate":0.5,"slow_ms":5000}'
# Processor only: success_rate, duplicate_rate (0..1)
curl -X POST localhost:9001/admin/faults -d '{"success_rate":0}'       # every payment fails
curl -X POST localhost:9001/admin/faults -d '{"duplicate_rate":1}'     # every webhook sent twice
```

The supplier's `OUT_OF_STOCK_SKUS` env var (comma-separated product IDs) makes those products answer 409, which refunds the order at once. Start-up env vars: the processor reads `PAY_DELAY` (default 2s), `SUCCESS_RATE` (0.9), `DUPLICATE_RATE` (0.2) and `ERROR_RATE` (0.1). The supplier reads `ERROR_RATE` (0.2), `SLOW_RATE` (0.05), `SLOW_MS` (10000) and `OUT_OF_STOCK_SKUS`. The worker reads `OUTBOX_MAX_ATTEMPTS` (default 8) and `OUTBOX_BASE_BACKOFF` (default 1s).

## Observability

- Grafana: http://localhost:3001 (anonymous admin, no login). Dashboard: http://localhost:3001/d/topup-engine
- Traces in Tempo, logs in Loki and metrics in Prometheus, all through Grafana's Explore. Log lines carry the trace ID.
- Prometheus: http://localhost:9090

## Known behaviour

- Idempotency hashes the raw request body. A client that re-serializes the same fields differently (key order, spacing) with the same key gets 422.
- The circuit-state gauge only changes when a call is made. With two worker replicas, an idle replica can still show "open" after `make heal-supplier` until its next supplier call.

See [IMPROVEMENTS.md](IMPROVEMENTS.md) for what v1 leaves out.
