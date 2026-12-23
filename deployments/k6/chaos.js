// Paced k6 scenario for SIGKILL recovery testing (1 VU, ~6 req/s).
// Run with: RUN_ID=chaos2 k6 run deployments/k6/chaos.js
import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const TENANT = __ENV.TENANT || 'load';
const RUN_ID = __ENV.RUN_ID || 'chaos';
const TOKEN = __ENV.TOKEN || '';

function headers() {
  const h = { 'Content-Type': 'application/json', 'X-Tenant-ID': TENANT };
  if (TOKEN) h.Authorization = 'Bearer ' + TOKEN;
  return h;
}

export const options = { vus: 1, duration: __ENV.DURATION || '10s' };

export default function () {
  const txId = `${RUN_ID}-${__ITER}`;
  const body = JSON.stringify({
    tenant_id: TENANT, game_id: 'slots-A', round_id: `r-${txId}`,
    player_id: 'load-p1', vip_tier: 2, stake_minor: 1000, payout_minor: 400,
    wallet_class: 'REAL', occurred_at: '2026-12-23T12:00:00Z', currency: 'EUR',
    transaction_id: txId, idempotency_key: txId,
  });
  const r = http.post(`${BASE}/v1/settle-round`, body, { headers: headers() });
  check(r, { 'healthy or outage response': (res) => res.status === 200 || res.status >= 500 || res.status === 0 });
  sleep(0.15);
}
