// BASE_URL=http://localhost:3000 npm run simulate   (server needs ENABLE_EVAL=true)
import { createHmac, randomUUID } from 'node:crypto';
const BASE = process.env.BASE_URL || 'http://localhost:3000';
const SECRET = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const N = { orders: Number(process.env.ORDERS || 200), riders: Number(process.env.RIDERS || 100) };
const near = { lat: 26.8467, lng: 80.9462 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function call(method, path, token, body, headers = {}) {
  const res = await fetch(BASE + path, { method,
    headers: { ...(body && { 'content-type': 'application/json' }), ...(token && { authorization: `Bearer ${token}` }), ...headers },
    body: body && (typeof body === 'string' ? body : JSON.stringify(body)) });
  const json = await res.json();
  if (!res.ok && !(res.status === 409)) throw new Error(`${method} ${path} ${res.status} ${JSON.stringify(json)}`);
  return { ok: res.ok, json };
}
const { json: a } = await call('POST', '/api/eval/actors', null,
  { riders: N.riders, restaurants: 20, customers: 50, near, rider_capacity: 2 });
const owner = new Map(), carrying = new Map(a.riders.map((r) => [r.id, 0]));
const assigned = new Map();
let delivered = 0, maxLoad = 0, doubles = 0, running = true;

const riders = a.riders.map(async (r) => {
  const pos = { lat: near.lat + (Math.random() - 0.5) * 0.02, lng: near.lng + (Math.random() - 0.5) * 0.02 };
  let lastPing = 0;
  const jobs = [];
  while (running) {
    if (Date.now() - lastPing >= 5000) {
      pos.lat += (Math.random() - 0.5) * 0.0005;
      pos.lng += (Math.random() - 0.5) * 0.0005;
      await call('POST', `/api/riders/${r.id}/location`, r.token, pos);
      lastPing = Date.now();
    }
    for (const f of (await call('GET', `/api/riders/${r.id}/offers`, r.token)).json.offers) {
      if (!(await call('POST', `/api/riders/${r.id}/offers/${f.offer_id}/accept`, r.token)).ok) continue;
      if (assigned.has(f.order_id) && assigned.get(f.order_id) !== r.id) doubles++;
      assigned.set(f.order_id, r.id);
      carrying.set(r.id, carrying.get(r.id) + 1);
      maxLoad = Math.max(maxLoad, carrying.get(r.id));
      jobs.push({ id: f.order_id, at: Date.now() + 3000 + Math.random() * 5000 });
    }
    for (const j of jobs.filter((x) => x.at <= Date.now())) {
      jobs.splice(jobs.indexOf(j), 1);
      await call('POST', `/api/orders/${j.id}/status`, r.token, { status: 'PICKED_UP' });
      // count down before the server frees the slot, so a fast re-offer is not miscounted
      carrying.set(r.id, carrying.get(r.id) - 1);
      await call('POST', `/api/orders/${j.id}/status`, r.token, { status: 'DELIVERED' });
      delivered++;
    }
    await sleep(1000);
  }
});

const started = Date.now();
await sleep(1500);
for (let i = 0; i < N.orders; i++) {
  const c = a.customers[i % a.customers.length], rest = a.restaurants[i % a.restaurants.length];
  const { json: o } = await call('POST', '/api/orders', c.token, { restaurant_id: rest.id }, { 'idempotency-key': randomUUID() });
  owner.set(o.id, c);
  const raw = JSON.stringify({ id: randomUUID(), type: 'payment.succeeded', data: { order_id: o.id, amount: o.total } });
  const t = Math.floor(Date.now() / 1000);
  await call('POST', '/api/payments/webhook', null, raw,
    { 'x-signature': `t=${t},v1=${createHmac('sha256', SECRET).update(`${t}.${raw}`).digest('hex')}` });
  for (const status of ['ACCEPTED', 'READY']) await call('POST', `/api/orders/${o.id}/status`, rest.token, { status });
  await sleep(100);
}
while (delivered < N.orders && Date.now() - started < 180_000) await sleep(1000);
running = false;
await Promise.all(riders);
console.log({ orders: N.orders, assigned: assigned.size, delivered, maxLoad, doubleAssignments: doubles,
  seconds: Math.round((Date.now() - started) / 1000) });
process.exit(delivered === N.orders && !doubles && maxLoad <= 2 ? 0 : 1);
