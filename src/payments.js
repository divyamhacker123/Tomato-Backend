import { createHmac, timingSafeEqual } from 'node:crypto';
import { tx, logEvent } from './db.js';
import { config } from './config.js';
import { fail } from './errors.js';

const TOLERANCE_S = 300;
export const signPayload = (raw, t = Math.floor(Date.now() / 1000), secret = config.webhookSecret) =>
  `t=${t},v1=${createHmac('sha256', secret).update(`${t}.`).update(raw).digest('hex')}`;

export function verifySignature(header, raw) {
  const m = /^t=(\d{1,12}),v1=([a-f0-9]{64})$/i.exec(header || '');
  if (!m || !raw) fail(401, 'INVALID_SIGNATURE', 'Missing or malformed X-Signature');
  const expected = signPayload(raw, m[1]).split('v1=')[1];
  if (!timingSafeEqual(Buffer.from(expected, 'hex'), Buffer.from(m[2], 'hex')))
    fail(401, 'INVALID_SIGNATURE', 'Signature mismatch');
  if (Math.abs(Date.now() / 1000 - Number(m[1])) > TOLERANCE_S)
    fail(401, 'STALE_SIGNATURE', 'Timestamp outside tolerance');
}

export const handlePayment = ({ id, data }) => tx(async (run) => {
  const [o] = await run('SELECT * FROM orders WHERE id=$1 FOR UPDATE', [data.order_id]);
  if (!o) fail(404, 'ORDER_NOT_FOUND', 'No such order');
  const fresh = await run(`INSERT INTO payment_events(id,order_id,amount) VALUES($1,$2,$3)
    ON CONFLICT DO NOTHING RETURNING id`, [id, o.id, Math.round(data.amount)]);
  if (!fresh.length) return { received: true, duplicate: true };
  // throwing rolls back the event id too, so a corrected retry still works
  if (data.amount !== o.total) fail(422, 'AMOUNT_MISMATCH', 'Amount does not match the order total');
  if (o.payment_status === 'pending') {
    await run('UPDATE orders SET payment_status=$2 WHERE id=$1',
      [o.id, o.status === 'CANCELLED' ? 'refund_pending' : 'paid']);
    await logEvent(run, o.id, 'PAYMENT_SUCCEEDED');
  }
  return { received: true, duplicate: false };
});
