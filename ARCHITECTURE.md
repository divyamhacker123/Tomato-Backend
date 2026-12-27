# Architecture

Tomato dispatch backend: Node 22, Fastify 5, PostgreSQL 16 (source of truth), Redis 7 (rider locations,
pub/sub, BullMQ queue). One deployable. `ROLE=api` or `ROLE=worker` splits it into two processes; the
default runs both.

```
 customer / restaurant / rider apps
        |  HTTP (JWT)                         SSE (/track)
        v                                         ^
 +--------------+   enqueue    +---------+        |
 |  Fastify API |------------->| BullMQ  |        |
 | orders, auth,|              | (Redis) |        |
 | pings, pay   |              +----+----+        |
 +---+------+---+                   | job         |
     |      | GEOADD / ZADD         v             |
     |      v                +--------------+     |
     |  +--------+  publish  | Dispatch     |     |
     |  | Redis  |<----------| worker +     |-----+
     |  | GEO,   |  track:*  | 2 s sweeper  |
     |  | pubsub |           +------+-------+
     |  +--------+                  |
     v                              v
 +-----------------------------------------+
 |  PostgreSQL: users, riders, orders,     |
 |  offers, order_events, idempotency,     |
 |  payment_events                          |
 +-----------------------------------------+
```

## Modules (`src/`)

| Module | Responsibility |
|---|---|
| `app.js` | Routes, JSON-schema validation, the single error format, OpenAPI at `/docs`, rate limiting, eval hook |
| `auth.js` | JWT (HS256, 7 days), scrypt password hashing, `requireRole` (admin passes any role check) |
| `orders.js` | State machine, role rules per transition, idempotent creation |
| `dispatch.js` | Queue worker: find rider, create offer, expire offer, accept offer, 2-second sweeper |
| `riders.js` | Location store in Redis, nearest-rider search, offline detection, order-state mirror for tracking |
| `realtime.js` | SSE gateway: Redis pub/sub fan-out to open connections |
| `payments.js` | Webhook signature check and idempotent processing |
| `support.js` | Grounded support answers and delay classification |
| `geo.js` | Haversine distance and ETA |

## Data model (Postgres)

- `orders`: status, payment_status, `rider_id` (set only on accept), pickup and drop coordinates, timestamps.
- `riders`: `capacity` and `active_count`, with `CHECK (active_count >= 0 AND active_count <= capacity)`.
- `offers`: PENDING / ACCEPTED / EXPIRED / CANCELLED with `expires_at`. Partial unique indexes allow at most
  one PENDING and one ACCEPTED offer per order.
- `idempotency_keys` (customer_id, key) primary key, `payment_events` (event id) primary key.
- `order_events`: append-only timeline used by tracking and support.

All schema is created by `migrate()` at start-up under an advisory lock, so several instances can boot together.

## Order state machine

`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, plus `CANCELLED`. Anything else is 409
`ILLEGAL_TRANSITION`; a legal transition by the wrong role is 403.

| Transition | Who (admin can do any) |
|---|---|
| PLACED -> ACCEPTED, ACCEPTED -> READY | restaurant |
| READY -> PICKED_UP -> DELIVERED | the assigned rider |
| PLACED or ACCEPTED -> CANCELLED | customer, restaurant |
| READY -> CANCELLED | admin only |

`setStatus` runs in one transaction after `SELECT ... FOR UPDATE` on the order. ACCEPTED requires
`payment_status = 'paid'`. Cancelling a paid order sets `refund_pending`; cancelling or delivering an assigned
order decrements the rider's `active_count`. Moving to READY enqueues the dispatch job after the commit, so the
HTTP request never does dispatch work.

**Idempotent creation.** `POST /api/orders` inserts `(customer_id, key, sha256(canonical body))` first. A
concurrent request with the same key blocks on that row until the first transaction commits, then returns the
same order. The same key with a different body is 422. No second order is ever created.

## Dispatch (the part that must not double-assign)

1. READY enqueues job `d-<orderId>` (deduplicated while waiting).
2. The worker reads online riders within the radius from Redis GEO, nearest first. Radius is 5 km, times 1.5 when
   waiting orders outnumber online riders (surge). A rider who already holds an unpicked order from the same
   restaurant with a drop within 2 km is preferred (batching).
3. One transaction: lock the order row, stop if a PENDING offer exists, skip riders offered this order in the
   last 5 minutes, then for each candidate `SELECT ... FOR UPDATE SKIP LOCKED` on the rider. Load is recomputed
   after the lock as `active_count + pending unexpired offers`; the rider needs load below capacity. Insert an
   offer expiring 30 s from the database clock, and schedule an `expire` job.
4. The rider polls `GET /api/riders/:id/offers` and calls accept.
5. **Accept** is one transaction: lock order, lock offer, then
   `UPDATE riders SET active_count = active_count+1 WHERE id=$1 AND active_count < capacity`. Zero rows means
   409 `CAPACITY_FULL`. Then set `orders.rider_id` and mark the offer ACCEPTED.
6. **Expiry** is decided by the database clock after the locks are held, not by whether the timer job has run.
   An accept after 30 s gets 409 `OFFER_EXPIRED`, the offer is marked EXPIRED, and the order is re-queued for the
   next rider. A repeated accept of an already accepted offer returns 200.

**Why it is safe.** Locks are always taken in the order order -> offer -> rider, so there are no deadlocks.
Three independent layers stop a double assignment: the order row lock serialises everything about one order, the
partial unique indexes make a second PENDING or ACCEPTED offer impossible, and `rider_id` is only written inside
the accept transaction after the order is checked still unassigned. Capacity has two layers: the conditional
`UPDATE` and the `CHECK` constraint.

**Recovery.** A sweeper runs every 2 s: it expires overdue offers, re-queues READY orders with no pending offer
(also covers a lost job or a moment with no free rider), and removes offline riders.

## Rider locations

A ping is one Redis pipeline: `GEOADD riders:geo`, `ZADD riders:seen <now>`, `SMEMBERS rider:<id>:orders`. There
are no Postgres writes and no history: one entry per rider, overwritten. Search is `GEOSEARCH ... BYRADIUS ASC`
followed by a `ZMSCORE` filter that drops riders not seen in 60 s, so a silent rider is invisible to dispatch
immediately. A Lua script (atomic) removes stale riders from both keys, so a ping arriving mid-sweep is never
lost. Each ping also publishes a `location` event for the rider's active orders.

## Live tracking

After every committed change `syncOrder` mirrors the order into a Redis hash `order:<id>:track` and publishes on
`track:<id>`. `GET /api/orders/:id/track` authorises the caller (404 for strangers), subscribes first, then sends
a `snapshot`, so no event falls in the gap. Each API instance keeps one subscriber connection and fans out to its
open SSE responses. Events: `snapshot`, `status {status, rider_id, eta_seconds}`, `location {rider_id, lat, lng,
at, eta_seconds}`. A reconnect gets a fresh snapshot. EventSource cannot set headers, so `?access_token=` is
also accepted on this route.

ETA = road distance (straight line x 1.3) / rider speed. Before pickup it is the larger of remaining prep time and
rider-to-restaurant time, plus restaurant-to-customer time. After pickup it is rider-to-customer only. It is
null once the order is delivered or cancelled. It ignores traffic.

## Payments

`POST /api/payments/webhook` checks `X-Signature: t=<unix>,v1=<hex>` as HMAC-SHA256 of `"<t>.<raw body>"` over the
exact raw bytes, compared in constant time, with a 5-minute timestamp window (forged is 401
`INVALID_SIGNATURE`, old is 401 `STALE_SIGNATURE`). Processing locks the order, then inserts the event id into
`payment_events`; a repeat id returns 200 `{duplicate:true}` and changes nothing. An amount that differs from the
order total throws, which rolls back the event insert so a corrected retry still works. Payment never accepts the
order on its own: the restaurant can set ACCEPTED only after `payment_status = 'paid'`.

## AI support

`POST /api/support/ask` builds facts from the database (status, payment, rider location, ETA, timeline).
The delay reason is computed by rules in `classify()` from real timestamps, for example `RESTAURANT_NOT_ACCEPTED`,
`NO_RIDER_AVAILABLE`, `RIDERS_NOT_RESPONDING`, `RIDER_SIGNAL_LOST`; the model never decides it. `GET
/api/admin/delays` lists the reason for every active order for ops. With `ANTHROPIC_API_KEY` the model answers
through `list_my_orders` and `get_order` tools, and ownership is enforced inside the tool, not by the model. Any
answer that claims delivered, on the way or cancelled when the real status says otherwise is discarded
(`contradicts()`), as is any answer if no tool was used. Without a key, or on error or timeout, a template
answers from the same facts, and the response's `source` says which was used.

## Cross-cutting

- **Errors:** always `{"error":{"code","message","details"}}`, including validation (400), 404 routes and
  rate limiting (429).
- **Rate limiting:** per token, stored in Redis so it holds across instances; stricter on auth and support.
- **Order privacy:** reading someone else's order returns 404, not 403, so ids cannot be probed.

## Scaling

50,000 orders a day is a low write rate. The pressure point is pings: 10,000 riders every 5 s is 2,000 pings/s,
all Redis. If one Redis is not enough, shard the GEO keys by city or zone. API instances are stateless, so add
more behind a load balancer; SSE fans out over pub/sub. Add worker instances freely: dispatch correctness comes
from Postgres locks, not from there being one worker.

## Trade-offs and known gaps

- An assigned rider who goes silent before pickup is flagged `RIDER_SIGNAL_LOST`, not reassigned.
- Refunds are recorded as `refund_pending`; no provider call is made.
- Prices come from the client (no menu service); this is a demo shortcut.
- Riders poll for offers instead of receiving a push.
- Redis holds all live locations; if it is lost, riders reappear within one ping interval (5 s), but tracking
  mirrors are rebuilt only on the next state change.
- `POST /api/eval/actors` is unauthenticated by design and gated by `ENABLE_EVAL`; do not enable it in a real
  deployment.