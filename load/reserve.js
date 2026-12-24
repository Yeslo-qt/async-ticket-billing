import http from 'k6/http';
import { Counter } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://app:8000').replace(/\/$/, '');
const EVENT_ID = __ENV.EVENT_ID || '11111111-1111-4111-8111-111111111111';

const VUS = 5000;
const ITERATIONS_PER_VU = 1;
const EXPECTED_REQUESTS = 5000;
const EXPECTED_CREATED = 10;
const EXPECTED_CAPACITY_EXHAUSTED = 4990;

const reservations201 = new Counter('reservations_201');
const reservations409 = new Counter('reservations_409');
const reservations402 = new Counter('reservations_402');
const reservations5xx = new Counter('reservations_5xx');
const reservationsOther = new Counter('reservations_other');

export const options = {
  scenarios: {
    reserve: {
      executor: 'per-vu-iterations',
      vus: VUS,
      iterations: ITERATIONS_PER_VU,
      maxDuration: '3m',
      gracefulStop: '30s',
    },
  },
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  thresholds: {
    http_reqs: [`count==${EXPECTED_REQUESTS}`],
    reservations_201: [`count==${EXPECTED_CREATED}`],
    reservations_409: [`count==${EXPECTED_CAPACITY_EXHAUSTED}`],
    reservations_402: ['count==0'],
    reservations_5xx: ['count==0'],
    reservations_other: ['count==0'],
  },
};

export function setup() {
  return {
    eventId: EVENT_ID,
    runId: __ENV.RUN_ID || `${Date.now()}`,
  };
}

function seededUserId(vu) {
  const suffix = vu.toString(16).padStart(12, '0');
  return `00000000-0000-4000-8000-${suffix}`;
}

export default function (data) {
  const response = http.post(
    `${BASE_URL}/api/v1/events/${data.eventId}/reserve`,
    null,
    {
      headers: {
        'Idempotency-Key': `load-${data.runId}-${__VU}`,
        'X-User-Id': seededUserId(__VU),
      },
      tags: { name: 'reserve' },
      timeout: '60s',
    },
  );

  const status = response.status;
  if (status === 201) {
    reservations201.add(1);
  } else if (status === 409) {
    reservations409.add(1);
  } else if (status === 402) {
    reservations402.add(1);
  } else if (status >= 500) {
    reservations5xx.add(1);
  } else {
    reservationsOther.add(1);
  }
}
