import { redis } from './redis.js';
import { q } from './db.js';
import { config } from './config.js';
import { eta } from './geo.js';

// Hot path: Redis only, no Postgres writes. One entry per rider, overwritten per ping.
export async function ping(riderId, lat, lng) {
  const at = Date.now();
  const res = await redis.pipeline()
    .geoadd('riders:geo', lng, lat, riderId)
    .zadd('riders:seen', at, riderId)
    .smembers(`rider:${riderId}:orders`)
    .exec();
  for (const [err] of res) if (err) throw err;
  for (const orderId of res[2][1]) {
    const o = await redis.hgetall(`order:${orderId}:track`);
    if (!o.status) continue;
    for (const k of ['pickup_lat', 'pickup_lng', 'drop_lat', 'drop_lng']) o[k] = Number(o[k]);
    await publish(orderId, 'location', { rider_id: riderId, lat, lng, at, eta_seconds: eta(o, { lat, lng }) });
  }
}

export async function location(riderId) {
  if (!riderId) return null;
  const [[, pos], [, seen]] = await redis.pipeline()
    .geopos('riders:geo', riderId).zscore('riders:seen', riderId).exec();
  if (!pos?.[0] || Date.now() - Number(seen) > config.offlineAfterMs) return null;
  return { lng: Number(pos[0][0]), lat: Number(pos[0][1]), at: Number(seen) };
}

/** Online riders within radius, nearest first: [{id, distance}] */
export async function nearby(lat, lng, radiusM) {
  const found = await redis.geosearch('riders:geo', 'FROMLONLAT', lng, lat,
    'BYRADIUS', radiusM, 'm', 'ASC', 'COUNT', 500, 'WITHDIST');
  if (!found.length) return [];
  const seen = await redis.zmscore('riders:seen', ...found.map((f) => f[0]));
  const cutoff = Date.now() - config.offlineAfterMs;
  return found
    .map(([id, d], i) => ({ id, distance: Number(d), seen: Number(seen[i]) }))
    .filter((r) => r.seen >= cutoff);
}

const dropStale = `
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1000)
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('ZREM', KEYS[2], id)
end
return #ids`;
// Atomic, so a ping arriving mid-sweep cannot be removed.
export const sweepOffline = () =>
  redis.eval(dropStale, 2, 'riders:seen', 'riders:geo', `(${Date.now() - config.offlineAfterMs}`);

export const publish = (orderId, event, data) =>
  redis.publish(`track:${orderId}`, JSON.stringify({ event, data }));

/** Mirror committed order state into Redis for tracking, then notify subscribers. */
export async function syncOrder(orderId) {
  const [o] = await q('SELECT * FROM orders WHERE id=$1', [orderId]);
  const done = ['DELIVERED', 'CANCELLED'].includes(o.status);
  const m = redis.multi()
    .hset(`order:${o.id}:track`, {
      status: o.status, accepted_at: o.accepted_at?.toISOString() ?? '',
      pickup_lat: o.pickup_lat, pickup_lng: o.pickup_lng, drop_lat: o.drop_lat, drop_lng: o.drop_lng,
    })
    .expire(`order:${o.id}:track`, 86400);
  if (o.rider_id) m[done ? 'srem' : 'sadd'](`rider:${o.rider_id}:orders`, o.id);
  await m.exec();
  await publish(o.id, 'status', {
    status: o.status, rider_id: o.rider_id, eta_seconds: eta(o, await location(o.rider_id)),
  });
}
