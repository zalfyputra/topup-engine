# Improvements

What v1 leaves out, one line each.

## Order lifecycle

- Abandoned `pending` orders never expire: add a sweeper (`pending` older than 30 min → `payment_failed`) and a processor "cancel payment" call.
- If the last CreatePayment attempt gets a 5xx, the order fails, but the processor may still have taken the payment; the later `payment.succeeded` is ignored as stale, so money is taken on a `payment_failed` order. Refund on a late success.
- A database error while saving the payment ID on the last attempt dead-letters the event and leaves the order `pending` with a live processor payment until the `payment.succeeded` webhook stores the ID; if no webhook ever arrives, it needs the sweeper or reconciliation.
- A database error in the `order.paid` handler on the last attempt dead-letters the event and leaves the order in `fulfilling`, maybe with a voucher already issued. Add a sweeper for `fulfilling` orders with no live `order.paid` event.
- A dead `order.refund_requested` event leaves a refund stuck; it needs a human and an alert.
- No per-order fulfillment deadline: a short supplier outage only refunds after the final attempt (about 2 to 2.5 minutes at the defaults).
- No refunds or fulfillments tables: v1 is one payment, one voucher and one full refund per order, and the processor's refund ID is not stored. Add them for partial or repeated refunds, refund reconciliation, a per-attempt supplier audit or multi-item orders.

## API

- No authentication on the orders API: API keys per merchant/client.
- Idempotency keys kept forever: add 24 h TTL + cleanup job; scope keys per API client once auth exists.
- Idempotency hashes the raw body, so the same fields re-serialized differently return 422. Hash a canonical form instead.
- Unknown routes and wrong methods get the mux's plain-text 404/405, not the JSON error shape.
- A whitespace-only `Idempotency-Key` is accepted: validate the key format (length, charset).

## Outbox

- Outbox delivers in-process only: publish to a broker (NATS/Kafka) for external consumers; document per-order ordering guarantees.
- Outbox table grows forever: partition by month or delete processed rows after N days.
- Dead events need a human: admin endpoint to list/retry dead events; alert on `outbox_dead_total`.
- Worker shutdown waits for the in-flight batch: up to BatchSize × handler timeout (10 × 25s = 250s) against a provider that sends long `Retry-After`. Compose's 270s grace covers it, but changing the batch size or lease means raising the grace too. Bound the batch's total time instead.
- Webhook signature checking in `internal/payment` calls `fakes.Sign`, so production code imports the fakes package. Move `Sign` to its own small package.

## Operations

- Reconciliation job: compare our orders vs processor payments vs supplier vouchers daily.
- Alerting rules in Grafana (outbox lag, breaker open, refund rate).
- The circuit-state gauge only updates on a call, so an idle replica keeps showing "open" after the provider heals. Report state from a periodic callback.
- Load test (k6) with dashboards screenshotted for the README.
- `Retry-After` given as an HTTP date is not parsed; egress falls back to jittered backoff.
- Egress test gaps: rate limiter, `Retry-After`, exhausted retries, 429, cancel during backoff, nil `GetBody`.
- No supplier client tests: 429 handling and `ErrCircuitOpen` on the final attempt (which drives refunds).

## Fakes

- Fakes keep state in memory: restart loses idempotency memory.
- Fakes have no OpenTelemetry: traces stop at the worker's client spans and fake logs are not in Loki.
