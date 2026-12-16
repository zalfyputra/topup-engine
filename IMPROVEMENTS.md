# Improvements

What v1 leaves out, one line each.

## Order lifecycle

- Abandoned `pending` orders never expire: add a sweeper (`pending` older than 30 min → `payment_failed`) and a processor "cancel payment" call.
- If the last CreatePayment attempt gets a 5xx, the order fails, but the processor may still have taken the payment; the later `payment.succeeded` is ignored as stale, so money is taken on a `payment_failed` order. Refund on a late success.
- A database error while saving the payment ID on the last attempt dead-letters the event and leaves the order `pending` with a live processor payment. Needs the sweeper or reconciliation.
- A database error in the `order.paid` handler on the last attempt dead-letters the event and leaves the order in `fulfilling`, maybe with a voucher already issued. Add a sweeper for `fulfilling` orders with no live `order.paid` event.
- A dead `order.refund_requested` event leaves a refund stuck; it needs a human and an alert.
- No per-order fulfillment deadline: a short supplier outage only refunds after the final attempt (about 2 to 2.5 minutes at the defaults).
- No refunds or fulfillments tables: v1 is one payment, one voucher and one full refund per order, and the processor's refund ID is not stored. Add them for partial or repeated refunds, refund reconciliation, a per-attempt supplier audit or multi-item orders.
- `updated_at` only changes when the status changes (the trigger is `BEFORE UPDATE OF status`).

## API

- No authentication on the orders API: API keys per merchant/client.
- Idempotency keys kept forever: add 24 h TTL + cleanup job; scope keys per API client once auth exists.
- Idempotency hashes the raw body, so the same fields re-serialized differently return 422. Hash a canonical form instead.

## Outbox

- Outbox delivers in-process only: publish to a broker (NATS/Kafka) for external consumers; document per-order ordering guarantees.
- Outbox table grows forever: partition by month or delete processed rows after N days.
- Dead events need a human: admin endpoint to list/retry dead events; alert on `outbox_dead_total`.
- Worker shutdown can take about 130s in the worst case (the in-flight batch finishes); compose allows 150s, but other deployments must set a similar grace period.

## Operations

- Reconciliation job: compare our orders vs processor payments vs supplier vouchers daily.
- Alerting rules in Grafana (outbox lag, breaker open, refund rate).
- The circuit-state gauge only updates on a call, so an idle replica keeps showing "open" after the provider heals. Report state from a periodic callback.
- Load test (k6) with dashboards screenshotted for the README.

## Fakes

- Fakes keep state in memory: restart loses idempotency memory.
- Fakes have no OpenTelemetry: traces stop at the worker's client spans and fake logs are not in Loki.
