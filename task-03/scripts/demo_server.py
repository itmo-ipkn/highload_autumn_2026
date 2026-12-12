import json
from http.server import BaseHTTPRequestHandler, HTTPServer

import experiments


PAGE = '''<!doctype html><meta charset="utf-8"><style>
body{background:#101722;color:#e8eff7;font:20px/1.4 monospace;margin:28px}
h1{font:26px sans-serif;color:#95d4b8}pre{white-space:pre-wrap;margin:20px 0}
.meta{font:16px sans-serif;color:#9eb0ca;border-bottom:1px solid #334056;padding-bottom:16px}
</style><div class="meta">DDIA HW3 · Кротов Пётр · живые команды Docker Compose на ВМ</div><h1 id="title"></h1><pre id="out">Выполняется запрос…</pre>
<script>const part=location.pathname.slice(1)||'hadoop';document.querySelector('#title').textContent={hadoop:'HDFS и MapReduce',clickhouse:'ClickHouse · 10 млн событий',redis:'Redis · лидерборд и нагрузка'}[part];fetch('/api/'+part).then(r=>r.text()).then(t=>document.querySelector('#out').textContent=t);</script>'''


def live(part):
    if part == "hadoop":
        result = experiments.client("hdfs", "fsck", "/events/events.csv", "-files", "-blocks", "-locations").stdout
        lines = [line for line in result.splitlines() if "INFO " not in line]
        result = "$ hdfs fsck /events/events.csv -files -blocks -locations\n" + "\n".join(lines[:16])
        plain = json.loads((experiments.ARTIFACTS / "hadoop-plain.json").read_text())
        combined = json.loads((experiments.ARTIFACTS / "hadoop-combined.json").read_text())
        result += "\n\nСохранённые counters выполненных задач:\n"

        for key in ("Map output records", "Reduce input records", "BadRows"):
            result += f"{key:25s} без={plain['counters'][key]:>10}   с={combined['counters'][key]:>10}\n"

        return result

    if part == "clickhouse":
        query = """SELECT count(), min(event_time), max(event_time) FROM homework.events;
SELECT user_id, sum(amount) AS purchase_amount FROM homework.events WHERE event_type='purchase' GROUP BY user_id ORDER BY purchase_amount DESC LIMIT 10;
SELECT country, quantiles(0.5,0.9,0.99)(amount) FROM homework.events GROUP BY country ORDER BY country;"""

        return "$ clickhouse-client — проверка объёма, топ-10, квантили\n\n" + experiments.ch(query).stdout

    if part == "redis":
        command = experiments.COMPOSE + ["exec", "-T", "redis", "redis-cli", "--raw", "ZREVRANGE", "homework:leaderboard", "0", "9", "WITHSCORES"]
        result = "$ redis-cli ZREVRANGE homework:leaderboard 0 9 WITHSCORES\n" + experiments.command(command).stdout
        result += "\nИзмеренные прогоны: 10 000 ZADD + 2 000 ZREVRANGE каждый\n"

        for concurrency in (1, 10, 50):
            data = json.loads((experiments.ARTIFACTS / f"redis-c{concurrency}.json").read_text())
            result += f"concurrency={concurrency:2}  ops/s={data['operations_per_second']:9.2f}  p95={data['p95_ms']:6.3f} ms  errors={data['errors']}  correct={data['correct_top10']}\n"

        result += "\n" + (experiments.ARTIFACTS / "redis-aof-recovery.log").read_text().splitlines()[0]

        return result

    raise ValueError("Unknown demo part")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            if self.path in ("/hadoop", "/clickhouse", "/redis"):
                content = PAGE.encode()
                content_type = "text/html; charset=utf-8"
            elif self.path in ("/api/hadoop", "/api/clickhouse", "/api/redis"):
                content = live(self.path.rsplit("/", 1)[1]).encode()
                content_type = "text/plain; charset=utf-8"
            else:
                self.send_error(404)
                return

            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
        except Exception as error:
            self.send_error(500, str(error))


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 18888), Handler).serve_forever()
