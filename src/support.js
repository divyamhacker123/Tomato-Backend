import { q } from './db.js';
import { config } from './config.js';
import { fail } from './errors.js';
import { location } from './riders.js';
import { eta } from './geo.js';

/** Deterministic delay reason from real timestamps (the LLM never decides this). */
export function classify(o, ctx, now = Date.now()) {
  const mins = (t) => (now - new Date(t)) / 60000;
  if (o.status === 'DELIVERED' || o.status === 'CANCELLED') return 'NOT_APPLICABLE';
  if (o.status === 'PLACED') {
    if (o.payment_status !== 'paid') return mins(o.created_at) > 3 ? 'PAYMENT_PENDING' : 'ON_TIME';
    return mins(o.created_at) > 5 ? 'RESTAURANT_NOT_ACCEPTED' : 'ON_TIME';
  }
  if (o.status === 'ACCEPTED') return mins(o.accepted_at) > config.prepSeconds / 60 ? 'KITCHEN_DELAY' : 'ON_TIME';
  if (o.status === 'READY' && !o.rider_id) {
    if (ctx.expiredOffers >= 2) return 'RIDERS_NOT_RESPONDING';
    return mins(o.ready_at) > 2 ? 'NO_RIDER_AVAILABLE' : 'ON_TIME';
  }
  if (!ctx.rider) return 'RIDER_SIGNAL_LOST';
  if (o.status === 'READY') return mins(o.assigned_at) > 10 ? 'PICKUP_DELAY' : 'ON_TIME';
  return mins(o.picked_up_at) > 30 ? 'TRANSIT_DELAY' : 'ON_TIME';
}

export async function facts(o) {
  const rider = await location(o.rider_id);
  const events = await q('SELECT type, at FROM order_events WHERE order_id=$1 ORDER BY id', [o.id]);
  const expiredOffers = events.filter((e) => e.type === 'OFFER_EXPIRED').length;
  return {
    order_id: o.id, status: o.status, payment_status: o.payment_status, total: o.total,
    rider_assigned: Boolean(o.rider_id), rider_location: rider,
    eta_seconds: eta(o, rider), delay_reason: classify(o, { rider, expiredOffers }),
    timeline: events.map((e) => ({ type: e.type, at: e.at })),
  };
}

const describe = {
  PLACED: 'has been placed and is waiting for the restaurant to accept it',
  ACCEPTED: 'is being prepared by the restaurant',
  READY: 'is ready at the restaurant and waiting for pickup',
  PICKED_UP: 'has been picked up and is on the way',
  DELIVERED: 'has been delivered', CANCELLED: 'was cancelled',
};
const reasons = {
  PAYMENT_PENDING: 'We have not received payment confirmation yet.',
  RESTAURANT_NOT_ACCEPTED: 'The restaurant has not accepted it yet.',
  KITCHEN_DELAY: 'The kitchen is taking longer than usual.',
  RIDERS_NOT_RESPONDING: 'Riders we offered it to did not accept in time.',
  NO_RIDER_AVAILABLE: 'No rider is free nearby yet.',
  RIDER_SIGNAL_LOST: "We have lost the rider's live location.",
  PICKUP_DELAY: 'The pickup is taking longer than usual.',
  TRANSIT_DELAY: 'The trip is taking longer than usual.',
};
export const template = (f) => [
  `Your order ${describe[f.status]}.`,
  reasons[f.delay_reason],
  f.eta_seconds != null && `Estimated arrival in about ${Math.max(1, Math.round(f.eta_seconds / 60))} minutes.`,
].filter(Boolean).join(' ');

/** Reject model text that claims a state the order is not in. */
export function contradicts(text, status) {
  const claims = [
    [/\b(has been|was|is) delivered\b/i, ['DELIVERED']],
    [/\b(on (the|its) way|out for delivery|has been picked up)\b/i, ['PICKED_UP', 'DELIVERED']],
    [/\b(has been|was|is) cancell?ed\b/i, ['CANCELLED']],
  ];
  return claims.some(([re, ok]) => re.test(text) && !ok.includes(status));
}

const tools = [
  { name: 'list_my_orders', description: "The customer's recent orders with current status.",
    input_schema: { type: 'object', properties: {} } },
  { name: 'get_order', description: 'Live status, ETA, delay reason and timeline of one order.',
    input_schema: { type: 'object', properties: { order_id: { type: 'string' } }, required: ['order_id'] } },
];

async function askModel(user, question, orderId) {
  const messages = [{ role: 'user', content: `${question}${orderId ? `\n(order_id: ${orderId})` : ''}` }];
  let used = null;
  for (let turn = 0; turn < 4; turn++) {
    const res = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      signal: AbortSignal.timeout(10_000),
      headers: { 'content-type': 'application/json', 'x-api-key': config.anthropicKey, 'anthropic-version': '2023-06-01' },
      body: JSON.stringify({
        model: config.anthropicModel, max_tokens: 1024, tools, messages,
        system: 'You are food delivery support. Always call get_order before answering about an order. State only facts returned by tools. If a tool does not say something, say you do not know. Reply in 2-3 short sentences.',
      }),
    });
    if (!res.ok) throw new Error(`model API ${res.status}`);
    const msg = await res.json();
    const calls = msg.content.filter((c) => c.type === 'tool_use');
    if (!calls.length) {
      const answer = msg.content.filter((c) => c.type === 'text').map((c) => c.text).join(' ').trim();
      return { answer, used };
    }
    const results = [];
    for (const c of calls) {
      let out;
      if (c.name === 'list_my_orders') {
        out = await q('SELECT id,status,created_at FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 5', [user.sub]);
      } else {
        // ownership is enforced here, whatever id the model asks for
        const [o] = await q('SELECT * FROM orders WHERE id::text=$1 AND customer_id=$2', [String(c.input.order_id), user.sub]);
        if (o) used = await facts(o);
        out = o ? used : { error: 'order not found' };
      }
      results.push({ type: 'tool_result', tool_use_id: c.id, content: JSON.stringify(out) });
    }
    messages.push({ role: 'assistant', content: msg.content }, { role: 'user', content: results });
  }
  throw new Error('too many tool turns');
}

export async function ask(user, { question, order_id }) {
  const [o] = order_id
    ? await q('SELECT * FROM orders WHERE id=$1 AND customer_id=$2', [order_id, user.sub])
    : await q('SELECT * FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 1', [user.sub]);
  if (!o) fail(404, 'ORDER_NOT_FOUND', 'No order found');
  if (config.anthropicKey) {
    try {
      const { answer, used } = await askModel(user, question, o.id);
      if (answer && used && !contradicts(answer, used.status))
        return { answer, source: 'llm', order_id: used.order_id, status: used.status, delay_reason: used.delay_reason };
    } catch (e) { console.error('support model failed:', e.message); }
  }
  const f = await facts(o);
  return { answer: template(f), source: 'template', order_id: o.id, status: f.status, delay_reason: f.delay_reason };
}
