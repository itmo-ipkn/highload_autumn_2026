// Нагрузка на rate limiter: на каждый запрос INCR ключа rl:user:<id>,
// при создании ключа — EXPIRE. Разрешено, пока счётчик не больше лимита.
#include <hiredis/hiredis.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

using namespace std;

struct Options {
    string host = "redis";
    int port = 6379;
    long requests = 20000;
    int users = 50;
    int limit = 100;
    int window = 60;
    int threads = 8;
};

struct Result {
    long allowed = 0;
    long blocked = 0;
    long windows = 0;
    vector<long> latency_us;
};

int main(int argc, char** argv) {
    Options opt;
    for (int i = 1; i + 1 < argc; i += 2) {
        const string key = argv[i];
        const string value = argv[i + 1];
        if (key == "--host") {
            opt.host = value;
        } else if (key == "--port") {
            opt.port = stoi(value);
        } else if (key == "--requests") {
            opt.requests = stol(value);
        } else if (key == "--users") {
            opt.users = stoi(value);
        } else if (key == "--limit") {
            opt.limit = stoi(value);
        } else if (key == "--window") {
            opt.window = stoi(value);
        } else if (key == "--threads") {
            opt.threads = stoi(value);
        } else {
            printf("неизвестный параметр: %s\n", key.c_str());
            return 2;
        }
    }

    printf("нагрузка: %ld запросов, %d пользователей, лимит %d/%ds, потоков %d\n", opt.requests,
           opt.users, opt.limit, opt.window, opt.threads);

    vector<Result> results(static_cast<size_t>(opt.threads));
    atomic<long> next{0};
    const auto started = chrono::steady_clock::now();
    vector<thread> pool;

    for (int t = 0; t < opt.threads; ++t) {
        pool.emplace_back([&, t] {
            Result& result = results[static_cast<size_t>(t)];
            redisContext* ctx =
                redisConnectWithTimeout(opt.host.c_str(), opt.port, timeval{1, 0});
            if (ctx == nullptr || ctx->err) {
                return;
            }

            for (;;) {
                const long i = next++;
                if (i >= opt.requests) {
                    break;
                }
                const string key = "rl:user:" + to_string(i % opt.users + 1);
                const auto t0 = chrono::steady_clock::now();

                auto* reply = static_cast<redisReply*>(redisCommand(ctx, "INCR %s", key.c_str()));
                if (reply == nullptr) {
                    break;
                }
                const long count = static_cast<long>(reply->integer);
                freeReplyObject(reply);

                if (count == 1) {
                    ++result.windows;
                    auto* expire = static_cast<redisReply*>(
                        redisCommand(ctx, "EXPIRE %s %d", key.c_str(), opt.window));
                    if (expire != nullptr) {
                        freeReplyObject(expire);
                    }
                }

                result.latency_us.push_back(
                    chrono::duration_cast<chrono::microseconds>(chrono::steady_clock::now() - t0)
                        .count());
                if (count <= opt.limit) {
                    ++result.allowed;
                } else {
                    ++result.blocked;
                }
            }
            redisFree(ctx);
        });
    }
    for (auto& worker : pool) {
        worker.join();
    }

    const double seconds =
        chrono::duration<double>(chrono::steady_clock::now() - started).count();

    long allowed = 0;
    long blocked = 0;
    long windows = 0;
    vector<long> latency;
    for (auto& result : results) {
        allowed += result.allowed;
        blocked += result.blocked;
        windows += result.windows;
        latency.insert(latency.end(), result.latency_us.begin(), result.latency_us.end());
    }
    sort(latency.begin(), latency.end());
    auto pct = [&](double p) -> long {
        return latency.empty() ? 0 : latency[static_cast<size_t>(p * (latency.size() - 1))];
    };

    printf("запросов: %ld, allowed: %ld, blocked: %ld, окон: %ld\n", allowed + blocked, allowed,
           blocked, windows);
    printf("время: %.2f с, throughput: %.0f req/s\n", seconds,
           static_cast<double>(allowed + blocked) / seconds);
    printf("latency: p50=%ldus p90=%ldus p99=%ldus\n", pct(0.50), pct(0.90), pct(0.99));
    return 0;
}
