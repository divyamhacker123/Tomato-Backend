import { newRedis } from './redis.js';
import { location } from './riders.js';
import { getOrder, toJson } from './orders.js';
import { eta } from './geo.js';

const subs = new Map(); // channel -> Set<response>
let sub;
const send = (res, event, data) => res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);

export async function track(req, reply) {
  let order = await getOrder(req.user, req.params.id); // authorise before streaming
  if (!sub) {
    sub = newRedis();
    sub.on('message', (ch, raw) => {
      const { event, data } = JSON.parse(raw);
      for (const res of subs.get(ch) ?? []) send(res, event, data);
    });
  }
  reply.hijack();
  const res = reply.raw;
  res.writeHead(200, {
    'content-type': 'text/event-stream', 'cache-control': 'no-cache',
    connection: 'keep-alive', 'x-accel-buffering': 'no',
  });
  const channel = `track:${order.id}`;
  if (!subs.has(channel)) subs.set(channel, new Set());
  subs.get(channel).add(res);
  const beat = setInterval(() => res.write(': ping\n\n'), 15_000);
  res.on('close', () => {
    clearInterval(beat);
    const set = subs.get(channel);
    set?.delete(res);
    if (set && !set.size) { subs.delete(channel); sub.unsubscribe(channel); }
  });
  // subscribe first, then snapshot, so no change falls in between
  await sub.subscribe(channel);
  order = await getOrder(req.user, order.id);
  const rider = await location(order.rider_id);
  send(res, 'snapshot', { ...toJson(order), rider_location: rider, eta_seconds: eta(order, rider) });
}

export const closeStreams = () => {
  for (const set of subs.values()) for (const res of set) res.end();
  sub?.disconnect();
};
