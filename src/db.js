import pg from 'pg';
import { config } from './config.js';

export const pool = new pg.Pool({ connectionString: config.databaseUrl, max: 30 });
export const q = async (text, params) => (await pool.query(text, params)).rows;

export async function tx(fn) {
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    const out = await fn(async (t, p) => (await c.query(t, p)).rows);
    await c.query('COMMIT');
    return out;
  } catch (err) {
    await c.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    c.release();
  }
}

// Lock order everywhere: orders -> offers -> riders (prevents deadlocks).
const schema = `
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE TABLE IF NOT EXISTS users (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  role text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  email text UNIQUE, password_hash text,
  lat double precision, lng double precision);
CREATE TABLE IF NOT EXISTS riders (
  id uuid PRIMARY KEY REFERENCES users(id),
  capacity int NOT NULL CHECK (capacity > 0),
  active_count int NOT NULL DEFAULT 0,
  CHECK (active_count >= 0 AND active_count <= capacity));
CREATE TABLE IF NOT EXISTS orders (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  customer_id uuid NOT NULL REFERENCES users(id),
  restaurant_id uuid NOT NULL REFERENCES users(id),
  rider_id uuid REFERENCES riders(id),
  status text NOT NULL DEFAULT 'PLACED'
    CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status text NOT NULL DEFAULT 'pending'
    CHECK (payment_status IN ('pending','paid','refund_pending')),
  items jsonb NOT NULL, total int NOT NULL,
  pickup_lat double precision NOT NULL, pickup_lng double precision NOT NULL,
  drop_lat double precision NOT NULL, drop_lng double precision NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  accepted_at timestamptz, ready_at timestamptz, assigned_at timestamptz,
  picked_up_at timestamptz, delivered_at timestamptz);
CREATE INDEX IF NOT EXISTS orders_waiting ON orders(ready_at) WHERE status='READY' AND rider_id IS NULL;
CREATE INDEX IF NOT EXISTS orders_rider ON orders(rider_id) WHERE rider_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS offers (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id uuid NOT NULL REFERENCES orders(id),
  rider_id uuid NOT NULL REFERENCES riders(id),
  status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','CANCELLED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS one_pending_offer_per_order ON offers(order_id) WHERE status='PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS one_accepted_offer_per_order ON offers(order_id) WHERE status='ACCEPTED';
CREATE INDEX IF NOT EXISTS offers_rider ON offers(rider_id) WHERE status='PENDING';
CREATE INDEX IF NOT EXISTS offers_order ON offers(order_id);
CREATE TABLE IF NOT EXISTS order_events (
  id bigserial PRIMARY KEY, order_id uuid NOT NULL, type text NOT NULL,
  data jsonb NOT NULL DEFAULT '{}', at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS order_events_order ON order_events(order_id, id);
CREATE TABLE IF NOT EXISTS idempotency_keys (
  customer_id uuid NOT NULL, key text NOT NULL, request_hash text NOT NULL, order_id uuid,
  PRIMARY KEY (customer_id, key));
CREATE TABLE IF NOT EXISTS payment_events (
  id text PRIMARY KEY, order_id uuid NOT NULL, amount int NOT NULL, at timestamptz NOT NULL DEFAULT now());
`;

export async function migrate() {
  await tx(async (run) => {
    await run('SELECT pg_advisory_xact_lock(727274)');
    await run(schema);
  });
}

export const logEvent = (run, orderId, type, data = {}) =>
  run('INSERT INTO order_events(order_id,type,data) VALUES($1,$2,$3)', [orderId, type, data]);
