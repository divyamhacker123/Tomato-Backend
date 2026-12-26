import Redis from 'ioredis';
import { Queue } from 'bullmq';
import { config } from './config.js';

export const newRedis = () => new Redis(config.redisUrl, { maxRetriesPerRequest: null });
export const redis = newRedis();
export const queue = new Queue('dispatch', {
  connection: redis,
  defaultJobOptions: { removeOnComplete: true, removeOnFail: true },
});
// Same jobId while a job is waiting = deduplicated.
export const enqueueDispatch = (orderId) => queue.add('dispatch', { orderId }, { jobId: `d-${orderId}` });
