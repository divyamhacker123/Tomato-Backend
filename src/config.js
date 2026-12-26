const e = process.env;
const num = (v, d) => (v === undefined || v === '' ? d : Number(v));
if (e.NODE_ENV === 'production' && !e.JWT_SECRET) throw new Error('JWT_SECRET is required in production');

export const config = {
  port: num(e.PORT, 3000),
  databaseUrl: e.DATABASE_URL || 'postgres://tomato:tomato@localhost:5432/tomato',
  redisUrl: e.REDIS_URL || 'redis://localhost:6379',
  jwtSecret: e.JWT_SECRET || 'dev-only-secret',
  webhookSecret: e.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test',
  enableEval: e.ENABLE_EVAL === 'true',
  runApi: e.ROLE !== 'worker',
  runWorker: e.ROLE !== 'api',
  offerTtlMs: num(e.OFFER_TTL_MS, 30_000),
  offlineAfterMs: num(e.OFFLINE_AFTER_MS, 60_000),
  radiusM: num(e.DISPATCH_RADIUS_M, 5000),
  batching: e.BATCHING !== 'false',
  speedMps: num(e.RIDER_SPEED_MPS, 5),
  prepSeconds: num(e.PREP_SECONDS, 900),
  rateLimit: num(e.RATE_LIMIT_PER_MIN, 1200),
  adminEmail: e.ADMIN_EMAIL,
  adminPassword: e.ADMIN_PASSWORD,
  anthropicKey: e.ANTHROPIC_API_KEY,
  anthropicModel: e.ANTHROPIC_MODEL || 'claude-haiku-5-5',
};
