import { config } from './config.js';

export function metres(aLat, aLng, bLat, bLng) {
  const r = Math.PI / 180;
  const h = Math.sin(((bLat - aLat) * r) / 2) ** 2 +
    Math.cos(aLat * r) * Math.cos(bLat * r) * Math.sin(((bLng - aLng) * r) / 2) ** 2;
  return 12_742_000 * Math.asin(Math.sqrt(h));
}
// 1.3 = road distance vs straight line
export const travelSeconds = (m) => (m * 1.3) / config.speedMps;

export function eta(o, rider) {
  if (['DELIVERED', 'CANCELLED'].includes(o.status)) return null;
  const toDrop = travelSeconds(metres(o.pickup_lat, o.pickup_lng, o.drop_lat, o.drop_lng));
  if (o.status === 'PICKED_UP' && rider)
    return Math.round(travelSeconds(metres(rider.lat, rider.lng, o.drop_lat, o.drop_lng)));
  if (o.status === 'PICKED_UP') return Math.round(toDrop);
  const since = o.accepted_at ? (Date.now() - new Date(o.accepted_at)) / 1000 : 0;
  const prep = o.status === 'READY' ? 0 : Math.max(60, config.prepSeconds - since);
  const toPickup = rider
    ? travelSeconds(metres(rider.lat, rider.lng, o.pickup_lat, o.pickup_lng))
    : 300; // no rider yet: assume 5 minutes
  return Math.round(Math.max(prep, toPickup) + toDrop);
}
