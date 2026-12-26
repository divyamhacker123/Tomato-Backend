import jwt from 'jsonwebtoken';
import { randomBytes, scrypt, timingSafeEqual } from 'node:crypto';
import { promisify } from 'node:util';
import { config } from './config.js';
import { fail } from './errors.js';

const kdf = promisify(scrypt);
export const sign = (id, role) =>
  jwt.sign({ sub: id, role }, config.jwtSecret, { algorithm: 'HS256', expiresIn: '7d' });

export function verifyToken(token) {
  try { return jwt.verify(token, config.jwtSecret, { algorithms: ['HS256'] }); }
  catch { return fail(401, 'UNAUTHORIZED', 'Missing or invalid token'); }
}

export const requireRole = (...roles) => async (req) => {
  const header = req.headers.authorization || '';
  // EventSource cannot set headers, so the tracking route also takes ?access_token=
  const token = header.startsWith('Bearer ') ? header.slice(7) : req.query?.access_token;
  req.user = verifyToken(token);
  if (roles.length && req.user.role !== 'admin' && !roles.includes(req.user.role))
    fail(403, 'FORBIDDEN', 'Your role cannot do this');
};

export async function hashPassword(pw) {
  const salt = randomBytes(16);
  return `${salt.toString('hex')}:${(await kdf(pw, salt, 32)).toString('hex')}`;
}
export async function checkPassword(pw, stored) {
  const [salt, hash] = stored.split(':');
  return timingSafeEqual(await kdf(pw, Buffer.from(salt, 'hex'), 32), Buffer.from(hash, 'hex'));
}
