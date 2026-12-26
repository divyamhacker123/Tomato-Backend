import { Worker } from 'bullmq';
import { q, tx, logEvent } from './db.js';
import { config } from './config.js';
import { queue, redis, newRedis, enqueueDispatch } from './redis.js';
import { nearby, sweepOffline, syncOrder } from './riders.js';
import { metres } from './geo.js';
import { fail } from './errors.js';

const RETRY_SAME_RIDER = '5 minutes';
const load = `r.active_count + (SELECT count(*) FROM offers f WHERE f.rider_id=r.id
  AND f.status='PENDING' AND f.expires_at > clock_timestamp())`;

/** Surge: more waiting orders than online riders -> search wider. */
async function radius() {
  const [[{ waiting }], online] = await Promise.all([
    q(`SELECT count(*)::int AS waiting FROM orders WHERE status='READY' AND rider_id IS NULL`),
    redisOnline(),
  ]);
  return waiting > online ? config.radiusM * 1.5 : config.radiusM;
}
const redisOnline = () => redis.zcard('riders:seen');

/** Riders already carrying a not-yet-picked-up order from this restaurant, with a close drop. */
async function batchable(o, ids) {
  if (!config.batching || !ids.length) return new Set();
  const rows = await q(`SELECT rider_id, drop_lat, drop_lng FROM orders
    WHERE restaurant_id=$1 AND rider_id = ANY($2) AND status='READY'`, [o.restaurant_id, ids]);
  return new Set(rows.filter((r) => metres(o.drop_lat, o.drop_lng, r.drop_lat, r.drop_lng) < 2000)
    .map((r) => r.rider_id));
}

/** Offer a READY order to the best free rider. Idempotent; safe to run in parallel. */
export async function dispatch(orderId) {
  const [o] = await q(`SELECT * FROM orders WHERE id=$1 AND status='READY' AND rider_id IS NULL`, [orderId]);
  if (!o) return null;
  const near = await nearby(o.pickup_lat, o.pickup_lng, await radius());
  const batch = await batchable(o, near.map((r) => r.id));
  near.sort((a, b) => batch.has(b.id) - batch.has(a.id) || a.distance - b.distance);

  return tx(async (run) => {
    const [locked] = await run(`SELECT id FROM orders WHERE id=$1 AND status='READY'
      AND rider_id IS NULL FOR UPDATE`, [orderId]);
    if (!locked) return null;
    const pending = await run(`SELECT 1 FROM offers WHERE order_id=$1 AND status='PENDING'`, [orderId]);
    if (pending.length) return null;
    const tried = new Set((await run(`SELECT rider_id FROM offers WHERE order_id=$1
      AND created_at > now() - interval '${RETRY_SAME_RIDER}'`, [orderId])).map((r) => r.rider_id));

    for (const c of near) {
      if (tried.has(c.id)) continue;
      // SKIP LOCKED: a rider being claimed by another worker is passed over, not waited on.
      const [r] = await run('SELECT id FROM riders WHERE id=$1 FOR UPDATE SKIP LOCKED', [c.id]);
      if (!r) continue;
      // Re-read after the lock so the count includes offers committed by others.
      const [free] = await run(`SELECT 1 FROM riders r WHERE r.id=$1 AND ${load} < r.capacity`, [c.id]);
      if (!free) continue;
      const [offer] = await run(`INSERT INTO offers(order_id,rider_id,expires_at)
        VALUES($1,$2,clock_timestamp() + $3 * interval '1 millisecond') RETURNING *`,
        [orderId, c.id, config.offerTtlMs]);
      await logEvent(run, orderId, 'OFFERED', { rider_id: c.id, offer_id: offer.id });
      return offer;
    }
    return null;
  }).then(async (offer) => {
    if (offer) await queue.add('expire', { offerId: offer.id, orderId },
      { delay: config.offerTtlMs + 100, jobId: `x-${offer.id}` });
    return offer;
  });
}

export async function expireOffer(offerId, orderId) {
  const expired = await tx(async (run) => {
    await run('SELECT 1 FROM orders WHERE id=$1 FOR UPDATE', [orderId]);
    const rows = await run(`UPDATE offers SET status='EXPIRED'
      WHERE id=$1 AND status='PENDING' AND expires_at <= clock_timestamp() RETURNING rider_id`, [offerId]);
    if (rows.length) await logEvent(run, orderId, 'OFFER_EXPIRED', { rider_id: rows[0].rider_id });
    return rows.length > 0;
  });
  if (expired) await enqueueDispatch(orderId);
}

export async function acceptOffer(riderId, offerId) {
  const [seen] = await q('SELECT order_id FROM offers WHERE id=$1 AND rider_id=$2', [offerId, riderId]);
  if (!seen) fail(404, 'OFFER_NOT_FOUND', 'No such offer');
  const orderId = seen.order_id;

  const result = await tx(async (run) => {
    const [o] = await run('SELECT * FROM orders WHERE id=$1 FOR UPDATE', [orderId]);
    const [f] = await run(`SELECT *, expires_at <= clock_timestamp() AS late FROM offers
      WHERE id=$1 FOR UPDATE`, [offerId]);
    if (f.status === 'ACCEPTED' && o.rider_id === riderId) return { replay: true };
    if (f.status === 'EXPIRED' || (f.status === 'PENDING' && f.late)) {
      await run(`UPDATE offers SET status='EXPIRED' WHERE id=$1`, [offerId]);
      return { expired: true }; // commit the expiry, then report the error
    }
    if (f.status !== 'PENDING' || o.status !== 'READY' || o.rider_id)
      fail(409, 'OFFER_UNAVAILABLE', 'This order is no longer available');
    const claimed = await run(`UPDATE riders SET active_count=active_count+1
      WHERE id=$1 AND active_count < capacity RETURNING id`, [riderId]);
    if (!claimed.length) fail(409, 'CAPACITY_FULL', 'You are already at capacity');
    await run('UPDATE orders SET rider_id=$2, assigned_at=now() WHERE id=$1', [orderId, riderId]);
    await run(`UPDATE offers SET status='ACCEPTED' WHERE id=$1`, [offerId]);
    await logEvent(run, orderId, 'ASSIGNED', { rider_id: riderId });
    return {};
  });
  if (result.expired) {
    await enqueueDispatch(orderId);
    fail(409, 'OFFER_EXPIRED', 'The acceptance window has passed');
  }
  await syncOrder(orderId);
  return { order_id: orderId, rider_id: riderId, status: 'ACCEPTED' };
}

/** Safety net: recovers lost jobs and retries orders that had no free rider. */
export async function sweep() {
  await sweepOffline();
  const late = await q(`SELECT id, order_id FROM offers WHERE status='PENDING' AND expires_at <= clock_timestamp() LIMIT 500`);
  for (const f of late) await expireOffer(f.id, f.order_id);
  const waiting = await q(`SELECT id FROM orders o WHERE status='READY' AND rider_id IS NULL
    AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING')
    ORDER BY ready_at LIMIT 500`);
  for (const o of waiting) await enqueueDispatch(o.id);
}

export function startWorker() {
  const connection = newRedis();
  const worker = new Worker('dispatch', async (job) => {
    if (job.name === 'dispatch') await dispatch(job.data.orderId);
    else await expireOffer(job.data.offerId, job.data.orderId);
  }, { connection, concurrency: 16 });
  worker.on('failed', (job, err) => console.error('job failed', job?.name, err.message));
  let busy = false;
  const timer = setInterval(async () => {
    if (busy) return;
    busy = true;
    try { await sweep(); } catch (e) { console.error('sweep failed', e.message); } finally { busy = false; }
  }, 2000);
  return async () => { clearInterval(timer); await worker.close(); connection.disconnect(); };
}
