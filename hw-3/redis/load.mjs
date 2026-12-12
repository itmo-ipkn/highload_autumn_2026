import { createClient } from "redis";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

const [durationArg = "30", rateArg = "200", usersArg = "1", mode = "load"] = process.argv.slice(2);
const durationSeconds = Number(durationArg);
const rate = Number(rateArg);
const users = Number(usersArg);
if (![durationSeconds, rate, users].every(n => Number.isSafeInteger(n) && n > 0) ||
    !Number.isSafeInteger(durationSeconds * rate) ||
    !["load", "ttl"].includes(mode) || (mode === "ttl" && users !== 1)) {
  console.error("Usage: load.mjs [seconds] [requests/second total] [users] [load|ttl]; positive integers; ttl requires 1 user");
  process.exit(1);
}
const requests = durationSeconds * rate;

const limit = 100;
const windowSeconds = 10;
const prefix = `rate:${randomUUID()}`;
const script = `
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
`;

const client = createClient({
  url: process.env.REDIS_URL ?? "redis://localhost:6379",
  socket: { connectTimeout: 5000, reconnectStrategy: false },
  disableOfflineQueue: true,
});

client.on("error", (error) => console.error("Redis:", error.message));

const check = (user) =>
  client.eval(script, {
    keys: [`${prefix}:${user}`],
    arguments: [String(windowSeconds)],
  });

try {
  await client.connect();
  console.log({
    requests,
    durationSeconds,
    rate,
    users,
    limit,
    windowSeconds,
    concurrency: 50,
    prefix,
  });

  let next = 0;
  let allowed = 0;
  let rejected = 0;
  let errors = 0;
  let firstError;

  const start = performance.now();

  // One small batch every 100 ms; never pile up unfinished batches.
  for (let tick = 0; tick < durationSeconds * 10; tick++) {
    await sleep(Math.max(0, start + tick * 100 - performance.now()));
    const batchEnd = Math.floor((tick + 1) * rate / 10);
    await Promise.all(Array.from({ length: Math.min(50, batchEnd - next) }, async () => {
      while (next < batchEnd) {
        const index = next++;
        try {
          const count = await check(index % users);
          if (count <= limit) allowed++;
          else rejected++;
        } catch (error) {
          errors++;
          firstError ??= error.message;
        }
      }
    }));
    if ((tick + 1) % 10 === 0) {
      console.log(`second=${(tick + 1) / 10} elapsedMs=${Math.round(performance.now() - start)} allowed=${allowed} rejected=${rejected} errors=${errors}`);
    }
  }
  await sleep(Math.max(0, start + durationSeconds * 1000 - performance.now()));

  console.log({
    allowed,
    rejected,
    errors,
    durationMs: Math.round(performance.now() - start),
  });

  if (errors) {
    console.error("First error:", firstError);
    process.exitCode = 1;
  } else if (mode === "ttl") {
    const ttl = await client.pTTL(`${prefix}:0`);

    console.log({ remainingTtlMs: ttl });

    if (ttl === -1) {
      throw new Error("Counter has no TTL");
    }
    await sleep(Math.max(0, ttl) + 100);

    const count = await check(0);

    console.log({ afterExpiry: { count, allowed: count <= limit } });

    if (count !== 1) {
      throw new Error("Expected a new counter after TTL");
    }
  }
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
} finally {
  if (client.isOpen) await client.disconnect();
}
