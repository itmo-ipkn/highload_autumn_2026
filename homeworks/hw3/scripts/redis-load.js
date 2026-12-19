import redis from 'k6/experimental/redis';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

const client = new redis.Client('redis://redis:6379');
const key = 'hw3:test:leaderboard';
const n = Number(__ENV.REDIS_USERS);
const iterations = Number(__ENV.REDIS_ITERATIONS);
const commands = ['zadd', 'zrevrange'];
const metrics = {};
const thresholds = {};
for (const name of commands) {
  metrics[name] = [new Counter(name + '_ops'), new Counter(name + '_errors'), new Trend(name + '_ms', true)];
  thresholds[name + '_ops'] = ['count==' + iterations];
  thresholds[name + '_errors'] = ['count==0'];
}
export const options = { vus: Number(__ENV.REDIS_VUS), iterations, thresholds, summaryTrendStats: ['p(95)'] };

async function measure(name, args, valid) {
  const [ops, errors, latency] = metrics[name];
  const start = Date.now();
  let failed = true;
  try {
    failed = !valid(await client.sendCommand(name, ...args));
  } catch (e) {
    if (__ITER === 0) console.error(name, String(e));
  } finally {
    latency.add(Date.now() - start);
    ops.add(1);
    errors.add(failed ? 1 : 0);
  }
}

export default async function () {
  const id = 1 + exec.scenario.iterationInTest % n;
  await measure('zadd', [key, 'XX', 'INCR', n, String(id)], result => {
    const gain = Number(result) - id;
    return gain >= n && Number.isSafeInteger(gain / n);
  });
  await measure('zrevrange', [key, 0, 9, 'WITHSCORES'], result => {
    if (!Array.isArray(result) || result.length !== 20) return false;
    let previous = Infinity;
    const seen = new Set();
    for (let i = 0; i < result.length; i += 2) {
      const member = Number(result[i]), score = Number(result[i + 1]);
      if (!Number.isInteger(member) || member < 1 || member > n || seen.has(member) ||
          !(score < previous && score >= member && Number.isSafeInteger((score - member) / n))) return false;
      seen.add(member);
      previous = score;
    }
    return true;
  });
}

export function handleSummary(data) {
  const lines = ['command     operations  errors    ops/s    p95(ms)'];
  for (const name of commands) {
    const ops = data.metrics[name + '_ops'].values;
    lines.push([name.padEnd(12), String(ops.count).padEnd(12), String(data.metrics[name + '_errors'].values.count).padEnd(10), ops.rate.toFixed(1).padEnd(9), data.metrics[name + '_ms'].values['p(95)'].toFixed(2)].join(''));
  }
  return { stdout: lines.join('\n') + '\n' };
}
