import { config } from './config.js';
import { migrate, q, pool } from './db.js';
import { buildApp } from './app.js';
import { startWorker } from './dispatch.js';
import { hashPassword } from './auth.js';
import { redis, queue } from './redis.js';

await migrate();
if (config.adminEmail && config.adminPassword) {
  await q(`INSERT INTO users(role,email,password_hash) VALUES('admin',$1,$2) ON CONFLICT (email) DO NOTHING`,
    [config.adminEmail.toLowerCase(), await hashPassword(config.adminPassword)]);
}
const stopWorker = config.runWorker ? startWorker() : null;
const app = config.runApi ? await buildApp() : null;
if (app) await app.listen({ port: config.port, host: '0.0.0.0' });
console.log(`tomato up: api=${config.runApi} worker=${config.runWorker} port=${config.port}`);

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.once(sig, async () => {
    await app?.close();
    await stopWorker?.();
    await queue.close();
    await pool.end();
    redis.disconnect();
    process.exit(0);
  });
}
