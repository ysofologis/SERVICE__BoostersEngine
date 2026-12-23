// k6 load scenario for SERVICE__BoostersEngine (play-money only).
// Run with:
//   BASE_URL=http://127.0.0.1:8080 TENANT=load VUS=8 DURATION=30s k6 run deployments/k6/load.js
// Requires the tenant row to exist in PostgreSQL (see docs/EXPERIMENT_REPORT.md).
import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const TENANT = __ENV.TENANT || 'load';
const TOKEN = __ENV.TOKEN || '';
const RUN_ID = __ENV.RUN_ID || 'r1';
const OCCURRED_AT = '2026-12-23T12:00:00Z';

function headers(extra = {}) {
  const h = { 'Content-Type': 'application/json', 'X-Tenant-ID': TENANT, ...extra };
  if (TOKEN) h.Authorization = 'Bearer ' + TOKEN;
  return h;
}

export const options = {
  vus: Number(__ENV.VUS || 8),
  duration: __ENV.DURATION || '30s',
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<1000'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  const def = {
    tenant_id: TENANT, slug: 'cashback', type: 'CASHBACK',
    params: { cashback_bps: 1000 }, priority: 1,
  };
  let r = http.post(`${BASE}/v1/definitions`,
    JSON.stringify({ tenant_id: TENANT, definition_json: JSON.stringify(def) }),
    { headers: headers() });
  if (r.status !== 201 && r.status !== 409) {
    throw new Error(`setup definition failed: ${r.status} ${r.body}`);
  }
  const defId = `${TENANT}:def:cashback:v1`;
  const camp = {
    tenant_id: TENANT, name: 'k6-load', definition_ids: [defId],
    budget_minor: 100000000,
    starts_at: '2026-01-01T00:00:00Z', ends_at: '2027-01-01T00:00:00Z',
  };
  // Deterministic campaign ID makes setup idempotent across repeated runs.
  const campaignId = `${TENANT}:campaign:k6-load:1767225600`;
  r = http.post(`${BASE}/v1/campaigns`,
    JSON.stringify({ tenant_id: TENANT, campaign_json: JSON.stringify(camp), activate: true }),
    { headers: headers() });
  if (r.status !== 201 && r.status !== 409 && r.status !== 500) {
    throw new Error(`setup campaign failed: ${r.status} ${r.body}`);
  }
  r = http.post(`${BASE}/v1/grants`, JSON.stringify({
    tenant_id: TENANT, player_id: 'load-p1', vip_tier: 2, country: 'GR',
    campaign_id: campaignId, definition_id: defId,
    activation_key: 'k6-grant-1', rounds: 1000000, cap_minor: 100000000,
    expires_at: '2027-01-01T00:00:00Z',
  }), { headers: headers() });
  if (r.status !== 201 && r.status !== 409) {
    throw new Error(`setup grant failed: ${r.status} ${r.body}`);
  }
  return { campaignId };
}

export default function () {
  const roundId = `${RUN_ID}-k6-${__VU}-${__ITER}`;
  const txId = `${RUN_ID}-k6-tx-${__VU}-${__ITER}`;
  const body = JSON.stringify({
    tenant_id: TENANT, game_id: 'slots-A', round_id: roundId,
    player_id: 'load-p1', vip_tier: 2, stake_minor: 1000,
    payout_minor: (__ITER % 2) * 500, wallet_class: 'REAL',
    occurred_at: OCCURRED_AT, currency: 'EUR',
    transaction_id: txId, idempotency_key: txId,
  });
  const first = http.post(`${BASE}/v1/settle-round`, body, { headers: headers() });
  const okFirst = check(first, {
    'settle status 200': (r) => r.status === 200,
    'trace hash present': (r) => r.status === 200 && !!JSON.parse(r.body).trace_hash,
  });
  if (!okFirst) return;
  const trace = JSON.parse(first.body).trace_hash;
  const dup = http.post(`${BASE}/v1/settle-round`, body, { headers: headers() });
  check(dup, {
    'duplicate replay status 200': (r) => r.status === 200,
    'duplicate replays same trace': (r) => r.status === 200 &&
      JSON.parse(r.body).trace_hash === trace && JSON.parse(r.body).replayed === true,
  });
}
