import test, { before, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

Object.assign(process.env, { ENABLE_EVAL: 'true', OFFER_TTL_MS: '5000', RATE_LIMIT_PER_MIN: '60', BATCHING: 'true' });
const { migrate, q, pool } = await import('../src/db.js');
const { redis, queue } = await import('../src/redis.js');
const { buildApp } = await import('../src/app.js');
const { startWorker } = await import('../src/dispatch.js');
const { signPayload } = await import('../src/payments.js');
const { sign } = await import('../src/auth.js');
const { classify, contradicts, template } = await import('../src/support.js');

let app, stop, base;
const near = { lat: 26.85, lng: 80.95 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function api(method, url, token, payload, headers = {}) {
  const r = await app.inject({ method, url, payload,
    headers: { ...(token && { authorization: `Bearer ${token}` }), ...headers } });
  return { status: r.statusCode, body: r.json() };
}
async function reset() {
  await queue.obliterate({ force: true }).catch(() => {});
  await redis.flushdb();
  await q('TRUNCATE users, riders, orders, offers, order_events, idempotency_keys, payment_events CASCADE');
}
const actors = async (riders, capacity = 2, customers = 1) => (await api('POST', '/api/eval/actors', null,
  { riders, restaurants: 1, customers, near, rider_capacity: capacity })).body;
const place = (a, i = 0) => api('POST', '/api/orders', a.customers[i].token,
  { restaurant_id: a.restaurants[0].id }, { 'idempotency-key': randomUUID() });
function pay(order) {
  const raw = JSON.stringify({ id: randomUUID(), type: 'payment.succeeded', data: { order_id: order.id, amount: order.total } });
  return api('POST', '/api/payments/webhook', null, raw,
    { 'content-type': 'application/json', 'x-signature': signPayload(raw) });
}
const status = (order, token, s) => api('POST', `/api/orders/${order.id}/status`, token, { status: s });
const ping = (r, p) => api('POST', `/api/riders/${r.id}/location`, r.token, p);
const offers = async (r) => (await api('GET', `/api/riders/${r.id}/offers`, r.token)).body.offers;
async function until(fn, ms = 6000) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error('timed out waiting');
    await sleep(50);
  }
}
/** Minimal SSE client over real HTTP. */
function sse(path, token) {
  const events = [], ctl = new AbortController();
  const done = fetch(`${base}${path}`, { headers: { authorization: `Bearer ${token}` }, signal: ctl.signal })
    .then(async (res) => {
      let buf = '';
      const dec = new TextDecoder();
      for await (const chunk of res.body) {
        buf += dec.decode(chunk, { stream: true });
        for (let i; (i = buf.indexOf('\n\n')) >= 0; buf = buf.slice(i + 2)) {
          const block = buf.slice(0, i);
          const ev = /^event: (.+)$/m.exec(block), data = /^data: (.+)$/m.exec(block);
          if (ev && data) events.push({ event: ev[1], data: JSON.parse(data[1]) });
        }
      }
    }).catch(() => {});
  return { events, close: () => { ctl.abort(); return done; } };
}

before(async () => {
  await migrate();
  app = await buildApp();
  await app.listen({ port: 0, host: '127.0.0.1' });
  base = `http://127.0.0.1:${app.server.address().port}`;
  stop = startWorker();
});
after(async () => { await stop(); await app.close(); await queue.close(); await pool.end(); redis.disconnect(); });

test('roles, validation and one consistent error format', async () => {
  await reset();
  const shape = (b) => { assert.ok(b.error.code && b.error.message, JSON.stringify(b)); };
  const reg = await api('POST', '/api/auth/register', null, { email: 'c@x.io', password: 'password123', role: 'customer', lat: 1, lng: 1 });
  assert.equal(reg.status, 201);
  assert.equal((await api('POST', '/api/auth/register', null, { email: 'C@x.io', password: 'password123', role: 'customer' })).body.error.code, 'EMAIL_TAKEN');
  assert.equal((await api('POST', '/api/auth/register', null, { email: 'a@x.io', password: 'password123', role: 'admin' })).status, 400);
  assert.equal((await api('POST', '/api/auth/login', null, { email: 'c@x.io', password: 'password123' })).status, 200);
  const bad = await api('POST', '/api/auth/login', null, { email: 'c@x.io', password: 'wrong-password' });
  assert.equal(bad.status, 401); shape(bad.body);

  const a = await actors(1);
  const key = { 'idempotency-key': randomUUID() };
  const asRider = await api('POST', '/api/orders', a.riders[0].token, { restaurant_id: a.restaurants[0].id }, key);
  assert.equal(asRider.status, 403); shape(asRider.body);
  const noAuth = await api('POST', '/api/orders', null, { restaurant_id: a.restaurants[0].id }, key);
  assert.equal(noAuth.status, 401); shape(noAuth.body);
  const forged = await api('POST', '/api/orders', 'not.a.jwt', { restaurant_id: a.restaurants[0].id }, key);
  assert.equal(forged.status, 401);
  const badBody = await api('POST', '/api/orders', a.customers[0].token, { restaurant_id: 'nope' }, key);
  assert.equal(badBody.status, 400); assert.equal(badBody.body.error.code, 'VALIDATION_ERROR');
  const noKey = await api('POST', '/api/orders', a.customers[0].token, { restaurant_id: a.restaurants[0].id });
  assert.equal(noKey.status, 400); assert.equal(noKey.body.error.code, 'IDEMPOTENCY_KEY_REQUIRED');
  const missing = await api('GET', `/api/orders/${randomUUID()}`, a.customers[0].token);
  assert.equal(missing.status, 404); shape(missing.body);
  assert.equal((await api('GET', '/api/orders/not-a-uuid', a.customers[0].token)).status, 400);
  const route = await api('GET', '/api/nope', null);
  assert.equal(route.status, 404); shape(route.body);
  // a rider cannot post someone else's location, a customer cannot post any
  const a2 = await actors(1);
  assert.equal((await ping(a.riders[0], near)).status, 200);
  assert.equal((await api('POST', `/api/riders/${a2.riders[0].id}/location`, a.riders[0].token, near)).status, 403);
  assert.equal((await api('POST', `/api/riders/${a.riders[0].id}/location`, a.customers[0].token, near)).status, 403);
  assert.equal((await ping(a.riders[0], { lat: 123, lng: 0 })).status, 400);
  // admin-only route
  assert.equal((await api('GET', '/api/admin/delays', a.customers[0].token)).status, 403);
  assert.equal((await api('GET', '/api/admin/delays', sign(randomUUID(), 'admin'))).status, 200);
  // OpenAPI docs are served
  assert.equal((await app.inject({ url: '/docs/json' })).statusCode, 200);
});

test('cancellation rules, refunds, and capacity is released', async () => {
  await reset();
  const a = await actors(1, 1);
  const [cust, rest, rider] = [a.customers[0].token, a.restaurants[0].token, a.riders[0]];
  const admin = sign(randomUUID(), 'admin');
  await ping(rider, near);

  // customer cancels an unpaid PLACED order; it is terminal afterwards
  const o1 = (await place(a)).body;
  assert.equal((await status(o1, cust, 'CANCELLED')).body.status, 'CANCELLED');
  assert.equal((await status(o1, rest, 'ACCEPTED')).body.error.code, 'ILLEGAL_TRANSITION');
  assert.equal((await status(o1, cust, 'CANCELLED')).status, 409);

  // paid + ACCEPTED order cancelled by the restaurant becomes refund_pending
  const o2 = (await place(a)).body;
  await pay(o2);
  await status(o2, rest, 'ACCEPTED');
  assert.equal((await status(o2, rest, 'CANCELLED')).body.payment_status, 'refund_pending');

  // other roles cannot skip steps
  const o3 = (await place(a)).body;
  await pay(o3);
  assert.equal((await status(o3, rest, 'READY')).body.error.code, 'ILLEGAL_TRANSITION');
  assert.equal((await status(o3, cust, 'ACCEPTED')).status, 403);
  await status(o3, rest, 'ACCEPTED');
  await status(o3, rest, 'READY');
  // READY cannot be cancelled by the customer; only an admin can
  assert.equal((await status(o3, cust, 'CANCELLED')).status, 403);

  // a pending offer for a cancelled order can no longer be accepted
  const offer = await until(async () => (await offers(rider))[0]);
  assert.equal((await status(o3, admin, 'CANCELLED')).body.status, 'CANCELLED');
  const late = await api('POST', `/api/riders/${rider.id}/offers/${offer.offer_id}/accept`, rider.token);
  assert.equal(late.body.error.code, 'OFFER_UNAVAILABLE');

  // cancelling after assignment frees the rider's slot (capacity 1)
  const o4 = (await place(a)).body;
  await pay(o4);
  await status(o4, rest, 'ACCEPTED');
  await status(o4, rest, 'READY');
  const f4 = await until(async () => (await offers(rider))[0]);
  assert.equal((await api('POST', `/api/riders/${rider.id}/offers/${f4.offer_id}/accept`, rider.token)).status, 200);
  assert.equal((await q('SELECT active_count FROM riders WHERE id=$1', [rider.id]))[0].active_count, 1);
  await status(o4, admin, 'CANCELLED');
  assert.equal((await q('SELECT active_count FROM riders WHERE id=$1', [rider.id]))[0].active_count, 0);
  // only the assigned rider may mark pick-up; a stranger gets 404
  const a2 = await actors(1);
  assert.equal((await status(o4, a2.riders[0].token, 'PICKED_UP')).status, 404);
});

test('live tracking: snapshot, status and location events with a shrinking ETA', async () => {
  await reset();
  const a = await actors(1);
  const [cust, rest, rider] = [a.customers[0], a.restaurants[0], a.riders[0]];
  const o = (await place(a)).body;
  const pickup = o.pickup, drop = o.dropoff;
  await ping(rider, near);

  const stream = sse(`/api/orders/${o.id}/track`, cust.token);
  await until(() => stream.events.some((e) => e.event === 'snapshot'));
  assert.equal(stream.events[0].event, 'snapshot', 'snapshot is first');
  assert.equal(stream.events[0].data.status, 'PLACED');
  assert.equal(typeof stream.events[0].data.eta_seconds, 'number');

  // someone else's order cannot be tracked
  const other = await actors(0, 2, 1);
  const denied = await fetch(`${base}/api/orders/${o.id}/track`, { headers: { authorization: `Bearer ${other.customers[0].token}` } });
  assert.equal(denied.status, 404);

  await pay(o);
  await status(o, rest.token, 'ACCEPTED');
  await status(o, rest.token, 'READY');
  const f = await until(async () => (await offers(rider))[0]);
  await api('POST', `/api/riders/${rider.id}/offers/${f.offer_id}/accept`, rider.token);
  await until(() => stream.events.some((e) => e.event === 'status' && e.data.rider_id === rider.id));

  await ping(rider, pickup);
  await status(o, rider.token, 'PICKED_UP');
  await ping(rider, { lat: drop.lat + 0.02, lng: drop.lng });   // about 2.2 km away
  await ping(rider, { lat: drop.lat + 0.005, lng: drop.lng });  // about 550 m away
  await ping(rider, drop);                                       // arrived
  await until(() => stream.events.filter((e) => e.event === 'location').length >= 4);
  await status(o, rider.token, 'DELIVERED');
  await until(() => stream.events.some((e) => e.event === 'status' && e.data.status === 'DELIVERED'));
  await stream.close();

  const etas = stream.events.filter((e) => e.event === 'location').slice(-3).map((e) => e.data.eta_seconds);
  assert.ok(etas[0] > etas[1] && etas[1] > etas[2], `ETA should shrink: ${etas}`);
  assert.ok(etas[2] < 30, `ETA at the door should be near zero: ${etas[2]}`);
  const loc = stream.events.find((e) => e.event === 'location').data;
  assert.ok(typeof loc.lat === 'number' && typeof loc.lng === 'number' && loc.rider_id === rider.id);
  const statuses = stream.events.filter((e) => e.event === 'status').map((e) => e.data.status);
  for (const s of ['ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED']) assert.ok(statuses.includes(s), `missing ${s}`);
  assert.equal(stream.events.at(-1).data.eta_seconds, null, 'no ETA once delivered');

  // reconnecting gets a fresh snapshot with the final state
  const again = sse(`/api/orders/${o.id}/track`, cust.token);
  await until(() => again.events.length > 0);
  await again.close();
  assert.equal(again.events[0].data.status, 'DELIVERED');
});

test('support answers come from real order data and never invent a status', async () => {
  await reset();
  const a = await actors(0, 2, 2);
  const [c1, c2, rest] = [a.customers[0], a.customers[1], a.restaurants[0]];
  const ask = (c, body) => api('POST', '/api/support/ask', c.token, body);

  assert.equal((await ask(c1, { question: 'where is my order?' })).status, 404); // nothing to talk about

  const o = (await place(a)).body;
  const placed = (await ask(c1, { question: 'where is my order?' })).body;
  assert.equal(placed.status, 'PLACED');
  assert.equal(placed.order_id, o.id);
  assert.doesNotMatch(placed.answer, /delivered|on the way|picked up/i);

  // another customer's order id is invisible
  assert.equal((await ask(c2, { question: 'why is it late?', order_id: o.id })).status, 404);

  // delay classification comes from timestamps, not from the model
  await pay(o);
  await q(`UPDATE orders SET created_at = now() - interval '10 minutes' WHERE id=$1`, [o.id]);
  const late = (await ask(c1, { question: 'why is it late?' })).body;
  assert.equal(late.delay_reason, 'RESTAURANT_NOT_ACCEPTED');
  assert.match(late.answer, /restaurant has not accepted/i);
  const delays = (await api('GET', '/api/admin/delays', sign(randomUUID(), 'admin'))).body.delays;
  assert.deepEqual(delays.map((d) => [d.order_id, d.delay_reason]), [[o.id, 'RESTAURANT_NOT_ACCEPTED']]);

  await status(o, rest.token, 'CANCELLED');
  const cancelled = (await ask(c1, { question: 'where is my order?' })).body;
  assert.equal(cancelled.status, 'CANCELLED');
  assert.match(cancelled.answer, /cancelled/i);
  assert.doesNotMatch(cancelled.answer, /on the way|delivered/i);
  assert.equal((await ask(c1, { question: '' })).status, 400);
});

test('support guard and classifier (unit)', () => {
  assert.equal(contradicts('Your order has been delivered!', 'READY'), true);
  assert.equal(contradicts('Your order is on its way.', 'PLACED'), true);
  assert.equal(contradicts('Your order is on its way.', 'PICKED_UP'), false);
  assert.equal(contradicts('It was cancelled.', 'READY'), true);
  const now = Date.parse('2026-01-01T12:00:00Z');
  const ago = (m) => new Date(now - m * 60000).toISOString();
  const base = { status: 'READY', payment_status: 'paid', rider_id: null, ready_at: ago(5), created_at: ago(30) };
  assert.equal(classify(base, { expiredOffers: 0 }, now), 'NO_RIDER_AVAILABLE');
  assert.equal(classify(base, { expiredOffers: 2 }, now), 'RIDERS_NOT_RESPONDING');
  assert.equal(classify({ ...base, ready_at: ago(1) }, { expiredOffers: 0 }, now), 'ON_TIME');
  assert.equal(classify({ ...base, rider_id: 'r', assigned_at: ago(20) }, { rider: { lat: 1, lng: 1 } }, now), 'PICKUP_DELAY');
  assert.equal(classify({ ...base, rider_id: 'r' }, { rider: null }, now), 'RIDER_SIGNAL_LOST');
  assert.equal(classify({ ...base, status: 'PICKED_UP', rider_id: 'r', picked_up_at: ago(45) }, { rider: {} }, now), 'TRANSIT_DELAY');
  assert.equal(classify({ ...base, status: 'DELIVERED' }, {}, now), 'NOT_APPLICABLE');
  assert.match(template({ status: 'PICKED_UP', delay_reason: 'ON_TIME', eta_seconds: 300 }), /on the way.*5 minutes/);
});

test('rate limiting answers 429 in the standard error format', async () => {
  await reset();
  const a = await actors(0, 2, 1);
  const results = [];
  for (let i = 0; i < 80; i++) results.push(await api('GET', `/api/orders/${randomUUID()}`, a.customers[0].token));
  const limited = results.filter((r) => r.status === 429);
  assert.ok(limited.length > 0, 'expected some 429s after 60 requests');
  assert.equal(limited[0].body.error.code, 'RATE_LIMITED');
  // a different token has its own budget
  const b = await actors(0, 2, 1);
  assert.equal((await api('GET', `/api/orders/${randomUUID()}`, b.customers[0].token)).status, 404);
});

test('location pings only touch Redis: one overwritten entry per rider, no Postgres writes', async () => {
  await reset();
  const a = await actors(50);
  const before = (await q('SELECT count(*)::int AS n FROM order_events'))[0].n;
  const t0 = Date.now();
  for (let round = 0; round < 4; round++)
    await Promise.all(a.riders.map((r) => ping(r, { lat: near.lat + Math.random() * 0.01, lng: near.lng })));
  const perSec = Math.round((200 * 1000) / (Date.now() - t0));
  console.log(`# ${perSec} pings/s on this machine (in-process, includes JWT + validation)`);
  assert.equal(await redis.zcard('riders:geo'), 50, 'one geo entry per rider, overwritten');
  assert.equal((await q('SELECT count(*)::int AS n FROM order_events'))[0].n, before);
  assert.ok(perSec > 500);
});
