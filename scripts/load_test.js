import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  scenarios: {
    concurrent_ledger_transfers: {
      executor: 'ramping-vus',
      startVUs: 5,
      stages: [
        { duration: '15s', target: 25 },
        { duration: '30s', target: 50 },
        { duration: '10s', target: 0 },
      ],
      gracefulRampDown: '5s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<250'],
  },
};

export function setup() {
  const headers = {
    'Content-Type': 'application/json',
    'X-Client-ID': 'k6-setup',
  };

  const aedRes = http.post(`${BASE_URL}/v1/accounts`, JSON.stringify({
    user_id: 'k6-treasury-aed-user',
    currency: 'AED',
    initial_balance: 50000000,
  }), { headers });

  const usdResA = http.post(`${BASE_URL}/v1/accounts`, JSON.stringify({
    user_id: 'k6-usd-user-a',
    currency: 'USD',
    initial_balance: 50000000,
  }), { headers });

  const usdResB = http.post(`${BASE_URL}/v1/accounts`, JSON.stringify({
    user_id: 'k6-usd-user-b',
    currency: 'USD',
    initial_balance: 50000000,
  }), { headers });

  return {
    aedAccountId: aedRes.json('id'),
    usdAccountA: usdResA.json('id'),
    usdAccountB: usdResB.json('id'),
  };
}

export default function (data) {
  const vuId = `k6-vu-${__VU}`;
  const iterKey = `k6-${__VU}-${__ITER}-${Date.now()}`;

  // Alternate direction every iteration to stress concurrent bidirectional row locking
  const isEven = __ITER % 2 === 0;
  const src = isEven ? data.usdAccountA : data.usdAccountB;
  const dst = isEven ? data.usdAccountB : data.usdAccountA;

  const transferPayload = JSON.stringify({
    source_account_id: src,
    destination_account_id: dst,
    amount: 100,
    metadata: { vu: __VU, iter: __ITER },
  });

  const transferRes = http.post(`${BASE_URL}/v1/transfers`, transferPayload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Client-ID': vuId,
      'Idempotency-Key': iterKey,
    },
  });

  check(transferRes, {
    'transfer status is 201': (r) => r.status === 201,
  });

  // Verify idempotent replay returns cached 201 with X-Idempotent-Replayed: true
  const replayRes = http.post(`${BASE_URL}/v1/transfers`, transferPayload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Client-ID': vuId,
      'Idempotency-Key': iterKey,
    },
  });

  check(replayRes, {
    'idempotent replay status is 201': (r) => r.status === 201,
    'idempotent replay header set': (r) => r.headers['X-Idempotent-Replayed'] === 'true',
  });

  // Periodic cross-currency FX conversion (AED -> USD)
  if (__ITER % 5 === 0) {
    const fxRes = http.post(`${BASE_URL}/v1/fx-convert`, JSON.stringify({
      source_account_id: data.aedAccountId,
      destination_account_id: data.usdAccountB,
      amount: 367,
    }), {
      headers: {
        'Content-Type': 'application/json',
        'X-Client-ID': vuId,
        'Idempotency-Key': `fx-${iterKey}`,
      },
    });

    check(fxRes, {
      'fx-convert status is 201': (r) => r.status === 201,
    });
  }

  sleep(0.1);
}
