package io.github.dmuscipula.bigdatalab.redis

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import redis.clients.jedis.RedisClient

fun main(args: Array<String>) {
    val redisPort = System.getenv("REDIS_PORT") ?: "6379"
    val redisUrl = System.getenv("REDIS_URL") ?: "redis://127.0.0.1:$redisPort"
    val repeatWindow = "--repeat-window" in args
    val requestLimit = readPositiveInt("REQUEST_LIMIT", 10)
    val userCount = readPositiveInt("USER_COUNT", 200)
    val maxConcurrentUsers = readPositiveInt("MAX_CONCURRENT_USERS", 6)
    val attemptsPerUser = readPositiveInt("ATTEMPTS_PER_USER", 30)
    val progressEvery = readPositiveInt("PROGRESS_EVERY", 50)

    val script = checkNotNull(ClassLoader.getSystemResource("rate-limit.lua")) {
        "Missing rate-limit.lua resource"
    }.readText()
    val keyPrefix = "ratelimit:load:${UUID.randomUUID()}"
    val totalAttempts = userCount.toLong() * attemptsPerUser
    val dispatcher = Dispatchers.IO.limitedParallelism(maxConcurrentUsers)
    val startedAt = TimeSource.Monotonic.markNow()

    fun log(message: String) {
        println("[+${startedAt.elapsedNow().inWholeMilliseconds} ms] $message")
    }

    log("Users: $userCount, max concurrent: $maxConcurrentUsers, attempts per user: $attemptsPerUser")
    log("Limit per user: $requestLimit requests per 1-second window")

    RedisClient.create(redisUrl).use { redis ->
        runBlocking {
            suspend fun runRound() = coroutineScope {
                val completedUsers = AtomicInteger()
                val users = List(userCount) { index ->
                    async(dispatcher) {
                        val userId = index + 1
                        val key = "$keyPrefix:$userId"
                        val logUser = !repeatWindow && userId <= maxConcurrentUsers
                        if (logUser) {
                            log("User $userId started")
                        }

                        val userAllowed = countAllowedAttempts(
                            redis = redis,
                            script = script,
                            key = key,
                            attemptsPerUser = attemptsPerUser,
                            requestLimit = requestLimit,
                        )
                        if (logUser) {
                            log("User $userId finished: allowed=$userAllowed, rejected=${attemptsPerUser - userAllowed}")
                        }

                        val completed = completedUsers.incrementAndGet()
                        if (completed % progressEvery == 0) {
                            log("Completed users: $completed/$userCount")
                        }
                        userAllowed
                    }
                }
                users.awaitAll().sumOf { it.toLong() }
            }

            val allowed = runRound()
            val firstLabel = if (repeatWindow) "Round 1" else "Finished"
            log("$firstLabel: attempts=$totalAttempts, allowed=$allowed, rejected=${totalAttempts - allowed}")

            if (repeatWindow) {
                log("Waiting 1 second for counters to expire")
                delay(1.seconds)
                check(!redis.exists("$keyPrefix:1")) { "User 1 counter still exists after the window" }
                log("User 1 counter expired. Starting round 2 with the same keys")

                val allowedAfterExpiry = runRound()
                log("Round 2: attempts=$totalAttempts, allowed=$allowedAfterExpiry, rejected=${totalAttempts - allowedAfterExpiry}")
            }
        }
    }
}

private fun readPositiveInt(name: String, default: Int): Int {
    val value = System.getenv(name) ?: return default
    return requireNotNull(value.toIntOrNull()?.takeIf { it > 0 }) {
        "$name must be a positive integer"
    }
}

private fun countAllowedAttempts(
    redis: RedisClient,
    script: String,
    key: String,
    attemptsPerUser: Int,
    requestLimit: Int,
): Int {
    var allowed = 0
    repeat(attemptsPerUser) {
        val requestCount = redis.eval(script, 1, key) as Long
        if (requestCount <= requestLimit) {
            allowed++
        }
    }
    return allowed
}
