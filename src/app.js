import Fastify from 'fastify';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import rateLimit from '@fastify/rate-limit';
import { config } from './config.js';
import { AppError, fail } from './errors.js';
import { q, tx } from './db.js';
import { redis } from './redis.js';
import { requireRole, sign, hashPassword, checkPassword } from './auth.js';
import { createOrder, getOrder, setStatus, toJson } from './orders.js';
import { acceptOffer } from './dispatch.js';
import { ping } from './riders.js';
import { track, closeStreams } from './realtime.js';
import { verifySignature, handlePayment } from './payments.js';
import { ask, facts } from './support.js';

const uuid = { type: 'string', format: 'uuid' };
const lat = { type: 'number', minimum: -90, maximum: 90 };
const lng = { type: 'number', minimum: -180, maximum: 180 };
const point = { type: 'object', required: ['lat', 'lng'], properties: { lat, lng } };
const obj = (properties, required = Object.keys(properties)) => ({ type: 'object', required, properties });

export async function buildApp() {
  const app = Fastify({ logger: { level: process.env.LOG_LEVEL || 'warn' }, trustProxy: true, forceCloseConnections: true });

  app.setErrorHandler((err, req, reply) => {
    let status = err.status || err.statusCode || 500;
    let code = err.code, message = err.message, details = err.details;
    if (err.validation) [status, code, details] = [400, 'VALIDATION_ERROR', err.validation];
    else if (status === 429) code = 'RATE_LIMITED';
    else if (!(err instanceof AppError)) {
      code = status < 500 ? 'BAD_REQUEST' : 'INTERNAL_ERROR';
      if (status >= 500) { req.log.error(err); message = 'Something went wrong'; }
    }
    reply.code(status).send({ error: { code, message, details } });
  });
  app.setNotFoundHandler((req, reply) =>
    reply.code(404).send({ error: { code: 'NOT_FOUND', message: 'No such route' } }));

  // keep the exact bytes for webhook signatures
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (req, body, done) => {
    req.rawBody = body;
    try { done(null, body.length ? JSON.parse(body) : {}); }
    catch { done(new AppError(400, 'INVALID_JSON', 'Body is not valid JSON')); }
  });

  await app.register(swagger, { openapi: {
    info: { title: 'Tomato API', version: '1.0.0' },
    components: { securitySchemes: { bearer: { type: 'http', scheme: 'bearer', bearerFormat: 'JWT' } } },
  } });
  await app.register(swaggerUi, { routePrefix: '/docs' });
  await app.register(rateLimit, {
    max: config.rateLimit, timeWindow: '1 minute', redis,
    keyGenerator: (req) => req.headers.authorization || req.ip,
  });

  const route = (method, url, { roles, body, params, ...rest }, handler) => app.route({
    method, url, handler, ...rest,
    onRequest: roles ? requireRole(...roles) : undefined,
    schema: Object.fromEntries(Object.entries({
      body,
      params: params ?? (url.includes(':id')
        ? obj(Object.fromEntries(url.match(/:\w+/g).map((p) => [p.slice(1), uuid]))) : undefined),
      security: roles ? [{ bearer: [] }] : undefined,
    }).filter(([, v]) => v !== undefined)),
  });
  const self = (req) => {
    if (req.user.role !== 'admin' && req.user.sub !== req.params.id)
      fail(403, 'FORBIDDEN', 'You can only act as yourself');
  };

  route('GET', '/health', {}, async () => ({ ok: true }));

  const strict = { config: { rateLimit: { max: 30, keyGenerator: (r) => r.ip } } };
  const creds = { email: { type: 'string', format: 'email' }, password: { type: 'string', minLength: 8, maxLength: 100 } };
  route('POST', '/api/auth/register', { ...strict, body: obj({
    ...creds, role: { enum: ['customer', 'restaurant', 'rider'] }, lat, lng,
    capacity: { type: 'integer', minimum: 1, maximum: 5 },
  }, ['email', 'password', 'role']) }, async (req, reply) => {
    const { email, password, role, capacity = 2 } = req.body;
    if (role === 'restaurant' && (req.body.lat == null || req.body.lng == null))
      fail(400, 'VALIDATION_ERROR', 'Restaurants need lat and lng');
    const hash = await hashPassword(password);
    const id = await tx(async (run) => {
      const [u] = await run(`INSERT INTO users(role,email,password_hash,lat,lng) VALUES($1,$2,$3,$4,$5)
        ON CONFLICT (email) DO NOTHING RETURNING id`, [role, email.toLowerCase(), hash, req.body.lat, req.body.lng]);
      if (!u) fail(409, 'EMAIL_TAKEN', 'Email already registered');
      if (role === 'rider') await run('INSERT INTO riders(id,capacity) VALUES($1,$2)', [u.id, capacity]);
      return u.id;
    });
    reply.code(201);
    return { id, role, token: sign(id, role) };
  });
  route('POST', '/api/auth/login', { ...strict, body: obj(creds) }, async (req) => {
    const [u] = await q('SELECT * FROM users WHERE email=$1', [req.body.email.toLowerCase()]);
    if (!u || !(await checkPassword(req.body.password, u.password_hash)))
      fail(401, 'UNAUTHORIZED', 'Wrong email or password');
    return { id: u.id, role: u.role, token: sign(u.id, u.role) };
  });

  route('POST', '/api/orders', { roles: ['customer'], body: obj({
    restaurant_id: uuid, dropoff: point,
    items: { type: 'array', maxItems: 50, items: obj({
      name: { type: 'string', maxLength: 100 },
      qty: { type: 'integer', minimum: 1, maximum: 50 },
      price: { type: 'integer', minimum: 1, maximum: 100000 },
    }, []) },
  }, ['restaurant_id']) }, async (req, reply) => {
    const { order, replay } = await createOrder(req.user, req.headers['idempotency-key'], req.body);
    reply.code(201).header('idempotent-replay', String(replay));
    return toJson(order);
  });
  route('GET', '/api/orders/:id', { roles: ['customer', 'restaurant', 'rider'] },
    async (req) => toJson(await getOrder(req.user, req.params.id)));
  route('POST', '/api/orders/:id/status', {
    roles: ['customer', 'restaurant', 'rider'],
    body: obj({ status: { enum: ['ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED', 'PLACED'] } }),
  }, async (req) => toJson(await setStatus(req.user, req.params.id, req.body.status)));
  route('GET', '/api/orders/:id/track', { roles: ['customer', 'restaurant', 'rider'] }, track);

  route('POST', '/api/riders/:id/location', { roles: ['rider'], body: point }, async (req) => {
    self(req);
    await ping(req.params.id, req.body.lat, req.body.lng);
    return { ok: true };
  });
  route('GET', '/api/riders/:id/offers', { roles: ['rider'] }, async (req) => {
    self(req);
    return { offers: await q(`SELECT id AS offer_id, order_id, expires_at FROM offers
      WHERE rider_id=$1 AND status='PENDING' AND expires_at > clock_timestamp() ORDER BY created_at`, [req.params.id]) };
  });
  route('POST', '/api/riders/:id/offers/:offerId/accept', { roles: ['rider'] }, async (req) => {
    self(req);
    return acceptOffer(req.params.id, req.params.offerId);
  });

  route('POST', '/api/payments/webhook', {
    config: { rateLimit: false },
    body: obj({ id: { type: 'string', minLength: 1, maxLength: 200 }, type: { type: 'string' },
      data: obj({ order_id: uuid, amount: { type: 'number', minimum: 0 } }) }),
    preValidation: async (req) => verifySignature(req.headers['x-signature'], req.rawBody),
  }, async (req) => req.body.type === 'payment.succeeded'
    ? handlePayment(req.body) : { received: true, ignored: true });

  route('POST', '/api/support/ask', {
    roles: ['customer'], config: { rateLimit: { max: 30 } },
    body: obj({ question: { type: 'string', minLength: 1, maxLength: 500 }, order_id: uuid }, ['question']),
  }, async (req) => ask(req.user, req.body));
  route('GET', '/api/admin/delays', { roles: [] }, async (req) => {
    if (req.user.role !== 'admin') fail(403, 'FORBIDDEN', 'Admins only');
    const rows = await q(`SELECT * FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') ORDER BY created_at LIMIT 100`);
    const all = await Promise.all(rows.map(facts));
    return { delays: all.filter((f) => f.delay_reason !== 'ON_TIME')
      .map(({ order_id, status, delay_reason }) => ({ order_id, status, delay_reason })) };
  });

  if (config.enableEval) {
    const count = { type: 'integer', minimum: 0, maximum: 1000, default: 0 };
    route('POST', '/api/eval/actors', { body: obj({
      riders: count, restaurants: count, customers: count, near: point,
      rider_capacity: { type: 'integer', minimum: 1, maximum: 10, default: 2 },
    }, ['near']) }, async (req) => {
      const { near, rider_capacity: capacity } = req.body;
      const jitter = () => (Math.random() - 0.5) * 0.008; // about +/- 450 m
      return tx(async (run) => {
        const make = async (role, n) => {
          const out = [];
          for (let i = 0; i < n; i++) {
            const [u] = await run('INSERT INTO users(role,lat,lng) VALUES($1,$2,$3) RETURNING id',
              [role, near.lat + jitter(), near.lng + jitter()]);
            out.push({ id: u.id, token: sign(u.id, role) });
          }
          return out;
        };
        const riders = await make('rider', req.body.riders);
        for (const r of riders) {
          await run('INSERT INTO riders(id,capacity) VALUES($1,$2)', [r.id, capacity]);
          r.capacity = capacity;
        }
        return { riders, restaurants: await make('restaurant', req.body.restaurants),
          customers: await make('customer', req.body.customers) };
      });
    });
  }

  app.addHook('preClose', async () => closeStreams());
  return app;
}
