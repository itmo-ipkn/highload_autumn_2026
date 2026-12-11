"""Display captured experiment output; this script does not invent measurements."""

import html
import json
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "evidence"


def read(name):
    return (EVIDENCE / name).read_text()


def pre(value):
    return "<pre>" + html.escape(value.expandtabs(16)) + "</pre>"


def table(headers, rows):
    def row(values, tag):
        return "<tr>" + "".join(f"<{tag}>{html.escape(str(v))}</{tag}>" for v in values) + "</tr>"
    return "<table>" + row(headers, "th") + "".join(row(values, "td") for values in rows) + "</table>"


def hdfs_summary(name):
    replicated = read(name).split("Erasure Coded Block Groups:")[0]
    return "\n".join(re.sub(r"\t+", " ", line.strip()) for line in replicated.splitlines() if any(
        key in line for key in ["Status:", "Total size:", "Total blocks", "Under-replicated", "Missing", "Corrupt", "Average block", "Number of data-nodes"]
    ))


def pages():
    metrics = json.loads(read("hadoop-metrics.json"))
    redis = json.loads(read("redis-load.json"))
    blocks = "\n".join(
        re.sub(r"DatanodeInfoWithStorage\[([^,]+),[^\]]+\]", r"\1", line)
        for line in read("hadoop-before.txt").splitlines() if "Live_repl=" in line
    )
    yield "hadoop-1", "HDFS · блоки и реплики", "210 МиБ CSV → 14 блоков размером до 16 МиБ → 3 копии каждого блока", (
        pre(read("hadoop-generation.txt")) + pre(blocks) + pre(hdfs_summary("hadoop-before.txt"))
    )
    yield "hadoop-2", "MapReduce · эффект combiner", "Один вход, одинаковые итоговые суммы, разные объёмы shuffle", (
        table(["Counter", "Без combiner", "С combiner"], [
            [key, metrics["plain"][key], metrics["combiner"][key]] for key in metrics["plain"]
        ]) + pre("\n".join(line for line in read("hadoop-combiner.txt").splitlines() if not line.startswith("METRIC")))
        + "<p>Результат: event_type, количество событий, сумма в копейках. Эталон рассчитывает генератор.</p>"
    )
    yield "hadoop-3", "HDFS · отказ и восстановление", "DataNode3 остановлен → чтение и MapReduce → DataNode3 возвращён", (
        '<div class="columns"><div><h2>До отказа</h2>' + pre(hdfs_summary("hadoop-before.txt"))
        + '</div><div><h2>Один узел выключен</h2>' + pre(hdfs_summary("hadoop-degraded-fsck.txt"))
        + '</div><div><h2>После возврата</h2>' + pre(hdfs_summary("hadoop-restored.txt")) + "</div></div>"
        + pre(read("hadoop-degraded-read.txt"))
        + pre("\n".join(line for line in read("hadoop-degraded.txt").splitlines() if not line.startswith("METRIC")))
    )
    yield "clickhouse-1", "ClickHouse · события по часам", "10 000 000 строк, 3 месяца, MergeTree; показаны первые 15 групп", (
        pre(read("clickhouse-seed.txt")) + pre(read("clickhouse-01_hourly.txt"))
    )
    yield "clickhouse-2", "ClickHouse · топ покупателей", "Топ-10 пользователей по сумме purchase; запрос выполнен analyst_ro", (
        pre(read("clickhouse-02_top_users.txt")) + pre(read("clickhouse-security.txt"))
    )
    yield "clickhouse-3", "ClickHouse · распределение сумм", "Приближённые quantiles(0.5, 0.9, 0.99) по странам", (
        pre(read("clickhouse-03_quantiles.txt"))
        + "<p>Включены все типы событий. У view и click amount=0: поэтому медиана равна нулю.</p>"
        + "<p>Ненулевые суммы имеют неравномерное распределение: 10 000 × U⁴ с округлением до копеек.</p>"
    )
    yield "redis-1", "Redis · нагрузка на лидерборд", redis["scenario"], (
        table(["Операции", "Ошибки", "ops/s", "p50, ms", "p95, ms", "p99, ms", "Время, s"], [[
            redis[key] for key in ["operations", "errors", "operations_per_second", "p50_ms", "p95_ms", "p99_ms", "seconds"]
        ]]) + table(["Клиент", "ZADD", "ZREVRANGE", "Время, s", "p99, ms"], [list(worker.values()) for worker in redis["workers"]])
        + "<p>Закрытая нагрузка: каждый из 8 клиентов ждёт ответа перед следующей операцией. Это замер стенда, не предел Redis.</p>"
    )
    yield "redis-2", "Redis · правильность рейтинга", "Проверены все 8000 участников и их итоговые scores", (
        table(["Место", "Игрок", "Score"], [[i, *entry] for i, entry in enumerate(redis["top10"], 1)])
        + pre(f"all_scores_verified={redis['all_scores_verified']}\nplayers={redis['players']}\nevicted_keys={redis['evicted_keys']}")
        + "<p>Клиенты обновляют разные группы игроков; каждое повторное ZADD меняет score существующего участника.</p>"
    )
    yield "redis-3", "Redis · AOF и сохранность", "128 МиБ, noeviction; проверка после штатного перезапуска", (
        pre(json.dumps({key: redis["config"][key] for key in ["appendonly", "appendfsync", "maxmemory", "maxmemory-policy"]}, indent=2))
        + pre(f"used_memory_human={redis['memory']['used_memory_human']}")
        + pre(read("redis-policy.txt"))
        + pre("\n".join(line for line in read("redis-restart.txt").splitlines() if any(
            key in line for key in ["Graceful", "aof_enabled:", "aof_last_write_status:", "aof_current_size:", "loading:"])))
        + "<p>После рестарта все scores совпали. Этот опыт не доказывает отсутствие потерь при аварии: AOF everysec допускает потерю последних записей.</p>"
    )


def main():
    sections = []
    for index, (name, title, subtitle, content) in enumerate(pages(), 1):
        sections.append(f'<section id="{name}"><div class="eyebrow">HW3 / DDIA / DEVOPS <span>{index:02d} / 09</span></div>'
                        f'<h1>{title}</h1><p class="subtitle">{subtitle}</p>{content}'
                        '<footer>Снимок реального запуска · исходные результаты в evidence/ · '
                        + html.escape(read("run-time.txt").strip()) + '</footer></section>')
    page = """<!doctype html><html lang="ru"><meta charset="utf-8"><title>HW3 · результаты экспериментов</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#10151d;color:#e3eaf3;font:17px system-ui,sans-serif}
section{display:none;padding:32px 48px;min-height:100vh}section.active{display:block}
.eyebrow{font-size:14px;letter-spacing:2px;color:#90b5d1}.eyebrow span{float:right}h1{font-size:34px;margin:12px 0}
h2{font-size:20px}.subtitle{color:#a7c7df;margin:0 0 24px}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.5 monospace;background:#19232f;padding:14px 18px;border-radius:8px;margin:12px 0}
table{width:100%;border-collapse:collapse;font-size:17px;margin:16px 0}th,td{text-align:left;padding:11px 14px;border-bottom:1px solid #334455}th{color:#84d5be;background:#19232f}p{line-height:1.55}.columns{display:grid;grid-template-columns:repeat(3,1fr);gap:16px}.columns pre{font-size:12px}footer{margin-top:24px;color:#8092a7;font-size:13px}
</style>""" + "".join(sections) + """<script>
const pages=[...document.querySelectorAll('section')];
function show(){const target=pages.find(p=>p.id===location.hash.slice(1))||pages[0];pages.forEach(p=>p.classList.toggle('active',p===target));}
addEventListener('hashchange',show);addEventListener('keydown',e=>{let i=pages.findIndex(p=>p.classList.contains('active'));if(e.key==='ArrowRight')location.hash=pages[(i+1)%pages.length].id;if(e.key==='ArrowLeft')location.hash=pages[(i+pages.length-1)%pages.length].id;});show();
</script></html>"""
    (EVIDENCE / "report.html").write_text(page)


if __name__ == "__main__":
    main()
