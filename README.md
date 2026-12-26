# Tomato dispatch backend

Node 22, Fastify, PostgreSQL (source of truth), Redis (GEO, pub/sub, BullMQ queue).
One deployable; `ROLE=api` or `ROLE=worker` splits it.

## Run
    docker compose up --build        # API on :3000, OpenAPI docs on /docs
    npm ci && npm test               # needs Postgres + Redis; WIPES that database and Redis
    ENABLE_EVAL=true npm start
    ORDERS=200 RIDERS=100 npm run simulate

Deploy: any Docker host with managed Postgres and Redis (eviction policy `noeviction`).
Set the variables in `.env.example`.

## Quick start (curl)
    BASE=http://localhost:3000
    # test actors (needs ENABLE_EVAL=true); returns ids + JWTs for riders, restaurants, customers
    curl -s $BASE/api/eval/actors -H 'content-type: application/json' \
      -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":26.85,"lng":80.95},"rider_capacity":2}'
    curl -s $BASE/api/orders -H "authorization: Bearer $CUSTOMER" -H "idempotency-key: $(uuidgen)" \
      -H 'content-type: application/json' -d '{"restaurant_id":"'$RESTAURANT_ID'"}'
    curl -N "$BASE/api/orders/$ORDER_ID/track?access_token=$CUSTOMER"      # SSE
Happy path: place order -> payment webhook -> restaurant ACCEPTED -> READY -> rider GET `/api/riders/:id/offers`
-> POST `.../offers/:offerId/accept` -> PICKED_UP -> DELIVERED. Riders must ping a location to be dispatchable.

## Test hooks
`POST /api/eval/actors` (only when `ENABLE_EVAL=true`; unauthenticated by design, never enable it on a real
deployment), `GET /api/riders/:id/offers`, and the payment webhook signed with `PAYMENT_WEBHOOK_SECRET`
(`whsec_aiopen_r2_test` by default).

## Modules (src/)
app (routes, validation, errors) · auth · orders (state machine, idempotency) · dispatch (worker) ·
riders (locations) · realtime (SSE) · payments · support

## API notes
- Errors are always `{"error":{"code","message","details"}}`.
- `POST /api/auth/register`, `POST /api/auth/login`. Admin is seeded from `ADMIN_EMAIL`/`ADMIN_PASSWORD`.
- `POST /api/orders`: `{"restaurant_id", "dropoff"?: {lat,lng}, "items"?: [{name,qty,price}]}`.
  `dropoff` defaults to the customer's saved location. No menu service: prices come from the client (demo only).
- `POST /api/orders/:id/status`: `{"status": "..."}`.
- Payment does not auto-accept: the restaurant can set ACCEPTED only after payment succeeds.
- A repeated webhook event id returns 200 `{"duplicate":true}` and changes nothing. Bad or old (>5 min) signatures get 401.
- `GET /api/admin/delays` (admin): delay reason per active order.

| Transition | Who (admin can do any) |
|---|---|
| PLACED → ACCEPTED, ACCEPTED → READY | restaurant |
| READY → PICKED_UP → DELIVERED | assigned rider |
| PLACED or ACCEPTED → CANCELLED | customer, restaurant |
| READY → CANCELLED | admin |

## Tracking (SSE)
`GET /api/orders/:id/track` with a Bearer header or `?access_token=` (for EventSource).
Events: `snapshot`, `status` {status, rider_id, eta_seconds}, `location` {rider_id, lat, lng, at, eta_seconds}.
On reconnect a fresh snapshot is sent. ETA = distance × 1.3 / rider speed, plus remaining prep time.
It ignores traffic and the other stop of a batched trip.

## Design answers
**Double assignment.** Accept runs in one transaction: lock order row, lock offer, then
`UPDATE riders SET active_count = active_count+1 WHERE active_count < capacity`.
Database backstops: unique index on one PENDING and one ACCEPTED offer per order, and a CHECK
constraint on capacity. Offer creation locks the rider (`SKIP LOCKED`) and counts pending offers as
used capacity. Lock order is always order → offer → rider.

**Accept after timeout.** Expiry is judged by the database clock after the locks are held, not by
whether the timer job has run. A late accept gets 409 `OFFER_EXPIRED`, and the order is re-queued for
the next rider. A repeated accept of an already accepted offer returns 200.

**Lost jobs / no rider.** A sweeper runs every 2 s: expires overdue offers and re-queues READY orders
with no pending offer. A rider is not re-offered the same order for 5 minutes.

**Location scaling.** A ping touches only Redis (GEOADD, ZADD, SMEMBERS), overwriting one entry per
rider; no history. 10,000 riders at 5 s is 2,000 pings/s. Beyond one Redis: shard GEO keys by city,
run more stateless API instances (SSE fans out over pub/sub). Riders silent 60 s are filtered from
every search and removed by an atomic sweep.

## Bonus
- Batching: a rider with an unpicked order from the same restaurant and a drop within 2 km is preferred (`BATCHING=false` disables).
- Surge: radius ×1.5 when waiting orders outnumber online riders.
- Rate limiting: per token (`RATE_LIMIT_PER_MIN`), stricter on auth and support.

## AI support
With `ANTHROPIC_API_KEY`, the model answers through `list_my_orders` / `get_order` tools scoped to the
caller. Delay reasons are computed by rules, and answers that contradict the real status are discarded.
That check is pattern-based, not a proof. Without a key, a template answers from the same data
(`source` says which).

## Tests and CI
`npm test` runs two files against a real Postgres and Redis (it wipes both): `dispatch.test.js` (idempotency,
parallel dispatch and accept races, late accept, offline riders) and `api.test.js` (roles and error format,
cancellation and refunds, SSE tracking with a shrinking ETA, support grounding, rate limiting, ping path).
GitHub Actions runs them on every push (`.github/workflows/ci.yml`). `npm run simulate` drives 200 orders and
100 moving riders against a running server and exits non-zero on a double assignment, an over-capacity rider
or an undelivered order.

## Deploying
`render.yaml` is a Render blueprint (web service from the Dockerfile + Postgres + Redis with `noeviction`).
Any Docker host works: set the variables from `.env.example`. Put `ENABLE_EVAL=true` on the deployment you
want the automated tests to call.

## Known limitations
- A rider who is assigned but goes silent before pickup is flagged `RIDER_SIGNAL_LOST` but not reassigned.
- Refunds are only recorded (`refund_pending`); no provider call is made.
- A webhook whose amount differs from the order total is rejected with 422 and does not mark it paid.
- One Redis holds all rider locations; see "Location scaling" for how to shard.
- ETA ignores traffic and the second stop of a batched trip.
