import exec from 'k6/execution';
import http from 'k6/http';

const hosts = ['http://app:8000', 'http://app2:8000'];
const target = 30;
const skipRamp = __ENV.SKIP_RAMP === 'true';

export const options = {
  scenarios: {
    items: {
      executor: 'ramping-arrival-rate',
      startRate: skipRamp ? target : 4,
      timeUnit: '1s',
      preAllocatedVUs: 10,
      stages: [
        { target, duration: '2m' },
        { target, duration: '1h' },
      ],
    },
  },
};

const itemIds = new Map();
const params = {
  headers: { 'Content-Type': 'application/json' },
  timeout: '2s',
};

export default function () {
  const iteration = exec.scenario.iterationInTest;
  const host = hosts[iteration % hosts.length];
  const step = Math.floor(iteration / hosts.length) % 100;
  const items = host + '/items';

  switch (step) {
    case 10:
      return http.get(items + '/-1', params);
    case 35:
      return http.post(items, '{}', params);
    case 61:
      return http.get(items + '/invalid', params);
    case 85:
      return http.put(items + '/-1', JSON.stringify({ name: 'missing' }), params);
  }

  if (!itemIds.has(host) || step % 20 === 0) {
    const response = http.post(items, JSON.stringify({ name: 'sample' }), params);
    if (response.status === 201) {
      itemIds.set(host, response.json('id'));
    }
    return;
  }

  const url = http.url`${items}/${itemIds.get(host)}`;
  const response = step % 2 === 0
    ? http.put(url, JSON.stringify({ name: 'updated' }), params)
    : http.get(url, params);
  if (response.status === 404) {
    itemIds.delete(host);
  }
}
