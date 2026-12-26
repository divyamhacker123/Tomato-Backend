import test, { before, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

Object.assign(process.env, { ENABLE_EVAL: 'true', OFFER_TTL_MS: '1500', RATE_LIMIT_PER_MIN: '100000', BATCHING: 'true' });
const { migrate, q, pool } = await import('../src/db.js');
const { redis, queue } = await import('../src/redis.js');
const { buildApp } = await import('../src/app.js');
const { startWorker, dispatch } = await import('../src/dispatch.js');
const { signPayload } = await import('../src/payments.js');
const { sweepOffline, nearby } = await import('../src/riders.js');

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
const actors = async (riders, capacity = 2) => (await api('POST', '/api/eval/actors', null,
  { riders, restaurants: 1, customers: 1, near, rider_capacity: capacity })).body;
const pingAll = (a) => Promise.all(a.riders.map((r) =>
  api('POST', `/api/riders/${r.id}/location`, r.token, near)));
const place = (a, key = randomUUID()) => api('POST', '/api/orders', a.customers[0].token,
  { restaurant_id: a.restaurants[0].id }, { 'idempotency-key': key });
function pay(order, id = randomUUID(), t) {
  const raw = JSON.stringify({ id, type: 'payment.succeeded', data: { order_id: order.id, amount: order.total } });
  return api('POST', '/api/payments/webhook', null, raw,
    { 'content-type': 'application/json', 'x-signature': signPayload(raw, t) });
}
const status = (order, token, s) => api('POST', `/api/orders/${order.id}/status`, token, { status: s });
async function ready(a) {
  const o = (await place(a)).body;
  await pay(o);
  await status(o, a.restaurants[0].token, 'ACCEPTED');
  assert.equal((await status(o, a.restaurants[0].token, 'READY')).status, 200);
  return o;
}
const offers = async (r) => (await api('GET', `/api/riders/${r.id}/offers`, r.token)).body.offers;
const accept = (r, f) => api('POST', `/api/riders/${r.id}/offers/${f.offer_id}/accept`, r.token);

before(async () => { await migrate(); app = await buildApp(); await app.ready(); stop = startWorker(); });
after(async () => { await stop(); await app.close(); await queue.close(); await pool.end(); redis.disconnect(); });

test('idempotent creation, state machine, payment security', async () => {
  await reset();
  const a = await actors(0);
  const key = randomUUID();
  const made = await Promise.all(Array.from({ length: 10 }, () => place(a, key)));
  assert.equal(new Set(made.map((m) => m.body.id)).size, 1);
  const o = made[0].body;
  assert.equal((await status(o, a.restaurants[0].token, 'ACCEPTED')).body.error.code, 'PAYMENT_REQUIRED');
  assert.equal((await status(o, a.restaurants[0].token, 'DELIVERED')).body.error.code, 'ILLEGAL_TRANSITION');
  const raw = JSON.stringify({ id: 'x', type: 'payment.succeeded', data: { order_id: o.id, amount: o.total } });
  const forged = await api('POST', '/api/payments/webhook', null, raw, { 'content-type': 'application/json',
    'x-signature': signPayload(raw, undefined, 'wrong') });
  assert.equal(forged.status, 401);
  assert.equal((await pay(o, 'e0', 1000)).body.error.code, 'STALE_SIGNATURE');
  assert.equal((await pay(o, 'e1')).body.duplicate, false);
  assert.equal((await pay(o, 'e1')).body.duplicate, true);
  const help = await api('POST', '/api/support/ask', a.customers[0].token, { question: 'where is my order?' });
  assert.equal(help.body.status, 'PLACED');
});

test('parallel dispatch and accepts never double-assign or exceed capacity', async () => {
  await reset();
  const a = await actors(10, 2);
  await pingAll(a);
  const orders = [];
  for (let i = 0; i < 30; i++) orders.push(await ready(a));
  for (let round = 0; round < 8; round++) {
    await Promise.all(orders.flatMap((o) => [dispatch(o.id), dispatch(o.id)]));
    await Promise.all(a.riders.map(async (r) => {
      const mine = await offers(r);
      await Promise.all(mine.flatMap((f) => [accept(r, f), accept(r, f)]));
    }));
  }
  const riders = await q(`SELECT r.capacity, r.active_count, count(o.id)::int AS real
    FROM riders r LEFT JOIN orders o ON o.rider_id=r.id GROUP BY r.id`);
  for (const r of riders) { assert.ok(r.real <= r.capacity); assert.equal(r.real, r.active_count); }
  assert.equal(riders.reduce((s, r) => s + r.real, 0), 20);
  const dup = await q(`SELECT order_id FROM offers WHERE status='ACCEPTED' GROUP BY order_id HAVING count(*)>1`);
  assert.equal(dup.length, 0);
});

test('late accept is refused and the order moves to the next rider', async () => {
  await reset();
  const a = await actors(2, 1);
  await pingAll(a);
  await ready(a);
  await sleep(500);
  const first = a.riders.find(Boolean) && (await Promise.all(a.riders.map(async (r) => ({ r, f: (await offers(r))[0] })))).find((x) => x.f);
  assert.ok(first, 'worker created an offer');
  await sleep(2200);
  assert.equal((await accept(first.r, first.f)).body.error.code, 'OFFER_EXPIRED');
  const other = a.riders.find((r) => r.id !== first.r.id);
  const [next] = await offers(other);
  assert.ok(next, 'second rider was offered');
  assert.equal((await accept(other, next)).status, 200);
});

test('silent riders drop out of nearest search', async () => {
  await reset();
  const a = await actors(1);
  await pingAll(a);
  assert.equal((await nearby(near.lat, near.lng, 1000)).length, 1);
  await redis.zadd('riders:seen', Date.now() - 61_000, a.riders[0].id);
  assert.equal((await nearby(near.lat, near.lng, 1000)).length, 0);
  await sweepOffline();
  assert.equal(await redis.zcard('riders:geo'), 0);
});
