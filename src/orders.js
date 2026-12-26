import { createHash } from 'node:crypto';
import { q, tx, logEvent } from './db.js';
import { fail } from './errors.js';
import { enqueueDispatch } from './redis.js';
import { syncOrder } from './riders.js';

// from -> to -> roles allowed (admin may do any listed transition)
export const transitions = {
  PLACED: { ACCEPTED: ['restaurant'], CANCELLED: ['customer', 'restaurant'] },
  ACCEPTED: { READY: ['restaurant'], CANCELLED: ['customer', 'restaurant'] },
  READY: { PICKED_UP: ['rider'], CANCELLED: [] },
  PICKED_UP: { DELIVERED: ['rider'] },
  DELIVERED: {},
  CANCELLED: {},
};
const owns = (user, o) => user.role === 'admin' ||
  { customer: o.customer_id, restaurant: o.restaurant_id, rider: o.rider_id }[user.role] === user.sub;

export const toJson = (o) => ({
  id: o.id, status: o.status, total: o.total, payment_status: o.payment_status,
  customer_id: o.customer_id, restaurant_id: o.restaurant_id, rider_id: o.rider_id, items: o.items,
  pickup: { lat: o.pickup_lat, lng: o.pickup_lng }, dropoff: { lat: o.drop_lat, lng: o.drop_lng },
  created_at: o.created_at, ready_at: o.ready_at, delivered_at: o.delivered_at,
});

const canonical = (v) => Array.isArray(v) ? `[${v.map(canonical)}]`
  : v && typeof v === 'object' ? `{${Object.keys(v).sort().map((k) => `${JSON.stringify(k)}:${canonical(v[k])}`)}}`
  : JSON.stringify(v);

export async function createOrder(user, key, body) {
  if (!key || key.length > 200) fail(400, 'IDEMPOTENCY_KEY_REQUIRED', 'Send an Idempotency-Key header');
  const hash = createHash('sha256').update(canonical(body)).digest('hex');
  const out = await tx(async (run) => {
    // A concurrent request with the same key blocks here until the first one commits.
    const fresh = await run(`INSERT INTO idempotency_keys(customer_id,key,request_hash)
      VALUES($1,$2,$3) ON CONFLICT DO NOTHING RETURNING key`, [user.sub, key, hash]);
    if (!fresh.length) {
      const [prev] = await run('SELECT * FROM idempotency_keys WHERE customer_id=$1 AND key=$2', [user.sub, key]);
      if (prev.request_hash !== hash)
        fail(422, 'IDEMPOTENCY_KEY_REUSED', 'This key was used with a different request body');
      const [o] = await run('SELECT * FROM orders WHERE id=$1', [prev.order_id]);
      return { order: o, replay: true };
    }
    const [rest] = await run(`SELECT * FROM users WHERE id=$1 AND role='restaurant'`, [body.restaurant_id]);
    if (!rest) fail(404, 'RESTAURANT_NOT_FOUND', 'No such restaurant');
    const [cust] = await run('SELECT * FROM users WHERE id=$1', [user.sub]);
    const drop = body.dropoff ?? (cust?.lat != null ? cust : null);
    if (!drop) fail(400, 'VALIDATION_ERROR', 'dropoff {lat,lng} is required');
    const items = (body.items?.length ? body.items : [{ name: 'item' }])
      .map((i) => ({ name: i.name ?? 'item', qty: i.qty ?? 1, price: i.price ?? 100 }));
    const total = items.reduce((s, i) => s + i.qty * i.price, 0);
    const [o] = await run(`INSERT INTO orders
      (customer_id,restaurant_id,items,total,pickup_lat,pickup_lng,drop_lat,drop_lng)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *`,
      [user.sub, rest.id, JSON.stringify(items), total, rest.lat, rest.lng, drop.lat, drop.lng]);
    await run('UPDATE idempotency_keys SET order_id=$3 WHERE customer_id=$1 AND key=$2', [user.sub, key, o.id]);
    await logEvent(run, o.id, 'PLACED');
    return { order: o, replay: false };
  });
  if (!out.replay) await syncOrder(out.order.id);
  return out;
}

export async function getOrder(user, id) {
  const [o] = await q('SELECT * FROM orders WHERE id=$1', [id]);
  // 404 (not 403) so order ids cannot be probed
  if (!o || !owns(user, o)) fail(404, 'ORDER_NOT_FOUND', 'No such order');
  return o;
}

export async function setStatus(user, id, to) {
  const order = await tx(async (run) => {
    const [o] = await run('SELECT * FROM orders WHERE id=$1 FOR UPDATE', [id]);
    if (!o || !owns(user, o)) fail(404, 'ORDER_NOT_FOUND', 'No such order');
    const roles = transitions[o.status][to];
    if (!roles) fail(409, 'ILLEGAL_TRANSITION', `Cannot go from ${o.status} to ${to}`);
    if (user.role !== 'admin' && !roles.includes(user.role))
      fail(403, 'FORBIDDEN', `A ${user.role} cannot set ${to}`);
    if (to === 'ACCEPTED' && o.payment_status !== 'paid')
      fail(409, 'PAYMENT_REQUIRED', 'Payment has not succeeded yet');
    if (to === 'PICKED_UP' && !o.rider_id) fail(409, 'NO_RIDER', 'No rider is assigned');

    const stamp = { ACCEPTED: 'accepted_at', READY: 'ready_at', PICKED_UP: 'picked_up_at', DELIVERED: 'delivered_at' }[to];
    const [u] = await run(`UPDATE orders SET status=$2 ${stamp ? `, ${stamp}=now()` : ''},
      payment_status = CASE WHEN $2='CANCELLED' AND payment_status='paid' THEN 'refund_pending' ELSE payment_status END
      WHERE id=$1 RETURNING *`, [id, to]);
    if (to === 'CANCELLED')
      await run(`UPDATE offers SET status='CANCELLED' WHERE order_id=$1 AND status='PENDING'`, [id]);
    if (o.rider_id && (to === 'DELIVERED' || to === 'CANCELLED'))
      await run('UPDATE riders SET active_count=active_count-1 WHERE id=$1', [o.rider_id]);
    await logEvent(run, id, to, { by: user.role });
    return u;
  });
  await syncOrder(id);
  if (to === 'READY') await enqueueDispatch(id); // dispatch happens in the worker
  return order;
}
