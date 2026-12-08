import { createClient } from "redis";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

const [requestsArg = "5000", usersArg = "1", mode = "load"] =
  process.argv.slice(2);

const requests = Number(requestsArg);

const users = Number(usersArg);

if (
  ![requests, users].every((n) => Number.isSafeInteger(n) && n > 0) ||
  !["load", "ttl"].includes(mode) ||
  (mode === "ttl" && users !== 1)
) {
  console.error(
    "Usage: load.mjs [requests > 0] [users > 0] [load|ttl]; ttl requires 1 user",
  );
  process.exit(1);
}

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

  await Promise.all(
    Array.from({ length: Math.min(50, requests) }, async () => {
      while (next < requests) {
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
    }),
  );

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
