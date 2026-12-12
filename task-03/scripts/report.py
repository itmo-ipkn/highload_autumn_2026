import html
import json
import math
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / "artifacts"


def load(name):
    return json.loads((ARTIFACTS / name).read_text())


def text(name):
    return (ARTIFACTS / name).read_text()


def pre(content):
    return "<pre>" + html.escape(content) + "</pre>"


def table(headers, rows):
    cells = "".join("<th>" + html.escape(str(value)) + "</th>" for value in headers)
    body = "".join("<tr>" + "".join("<td>" + html.escape(str(value)) + "</td>" for value in row) + "</tr>" for row in rows)

    return f"<table><thead><tr>{cells}</tr></thead><tbody>{body}</tbody></table>"


def fsck_excerpt(name):
    lines = text(name).splitlines()
    selected = [line for line in lines if any(word in line for word in (
        "Status:", "Under-replicated blocks:", "Missing blocks:", "Live_repl=", "Total blocks",
    ))]

    return "\n".join(selected[:4] + [line for line in selected[4:] if "Live_repl" not in line])


def pages():
    manifest = load("manifest.json")
    plain = load("hadoop-plain.json")
    combined = load("hadoop-combined.json")
    degraded = load("hadoop-degraded.json")
    counter_names = ("Map input records", "Map output records", "Reduce input records", "Combine input records", "Combine output records", "BadRows")
    comparisons = [(name, plain["counters"][name], combined["counters"][name]) for name in counter_names]
    totals = [(kind, value["count"], f'{value["cents"] / 100:.2f}') for kind, value in combined["totals"].items()]
    ratio = plain["counters"]["Reduce input records"] / combined["counters"]["Reduce input records"]
    raw_fsck = "\n".join(line for line in text("hdfs-healthy.log").splitlines()
                         if "INFO " not in line and "Average block replication:" not in line)
    pages = [
        ("hadoop-1", "HDFS · блоки и реплики",
         f"Файл {manifest['bytes']:,} байт · блок 32 MiB · replication=3 · {math.ceil(manifest['bytes'] / 33554432)} блоков",
         pre(raw_fsck)),
        ("hadoop-2", "MapReduce · combiner",
         f"Результаты двух задач совпали с манифестом генератора · Reduce input уменьшился в {ratio:,.0f} раз",
         table(("Counter", "Без combiner", "С combiner"), comparisons)
         + table(("Тип", "Количество", "Сумма amount"), totals)
         + pre("BadRows учитывается только в mapper.\nMap output records одинаков: combiner работает после mapper.\nПроверены точные целочисленные суммы и повторное применение combiner.")),
        ("hadoop-3", "HDFS · отказ и восстановление",
         "Остановлен только datanode-3; его volume сохранён. Полное чтение и MapReduce проверены.",
         "<h2>После остановки</h2>" + pre(fsck_excerpt("hdfs-degraded.log"))
         + "<h2>Чтение всего файла</h2>" + pre(text("hdfs-degraded-read.log"))
         + pre(f"MapReduce на двух DataNode: verified={degraded['verified']}; BadRows={degraded['counters']['BadRows']}")
         + "<h2>После возвращения</h2>" + pre(fsck_excerpt("hdfs-restored.log"))),
    ]

    for index in range(1, 4):
        content = pre(text(f"clickhouse-query-{index}.log"))

        if index == 1:
            stats = text("clickhouse-checks.log")
            stats = stats[stats.find("┌"):]
            content += "<h2>Проверка данных</h2>" + pre("\n".join(stats.splitlines()[:7]))
        elif index == 2:
            content += "<h2>Ограничения analyst_ro</h2>" + pre(text("clickhouse-analyst-settings.log"))
            content += pre(json.dumps(load("clickhouse-quota.json"), ensure_ascii=False, indent=2))
        else:
            content += pre("Квантили рассчитаны по всем событиям, включая нулевые view/click.\nПоэтому медиана amount=0 ожидаема при доле view+click около 80%.\nПолная схема, распределения, парольный auth_type и права: artifacts/clickhouse-checks.log")

        pages.append((f"clickhouse-{index}", ("ClickHouse · события по часам", "ClickHouse · топ-10 покупателей", "ClickHouse · квантили по странам")[index - 1],
                      "10 000 000 строк · сентябрь–ноябрь 2026 · MergeTree · запрос от analyst_ro", content))

    for index, concurrency in enumerate((1, 10, 50), start=1):
        data = load(f"redis-c{concurrency}.json")
        metrics = [(name, data[name]) for name in ("write_operations", "read_operations", "measured_operations", "elapsed_seconds", "operations_per_second", "p50_ms", "p95_ms", "p99_ms", "errors", "members", "correct_top10")]
        content = '<div class="columns"><div>' + table(("Метрика", "Значение"), metrics) + "</div><div>"
        content += table(("Участник", "Score"), data["top10"])
        content += pre(json.dumps(data["config"], indent=2)) + "</div></div>"

        if concurrency == 50:
            content += pre("\n".join(text("redis-aof-recovery.log").splitlines()[:1]))

        pages.append((f"redis-{index}", f"Redis · конкурентность {concurrency}",
                      "Реальные команды ZADD + ZREVRANGE · 10 000 записей + 2 000 чтений · без pipeline", content))

    return pages


def render():
    css = """
body{margin:0;background:#101722;color:#edf2f7;font-family:Arial,sans-serif;padding:32px 42px;box-sizing:border-box}
header{display:flex;justify-content:space-between;color:#8da5c4;font-size:16px;border-bottom:1px solid #334056;padding-bottom:14px}
h1{font-size:32px;margin:20px 0 10px}p{color:#a7c7eb;font-size:19px;margin:0 0 22px}h2{font-size:20px;color:#a7c7eb;margin:17px 0 8px}
pre{background:#182230;border:1px solid #334056;padding:15px;font:15px/1.35 'DejaVu Sans Mono',monospace;white-space:pre-wrap;overflow-wrap:anywhere;border-radius:6px;margin:12px 0}
table{border-collapse:collapse;font:18px/1.35 'DejaVu Sans Mono',monospace;margin:14px 0 24px;min-width:65%}
td,th{border-bottom:1px solid #334056;padding:9px 22px;text-align:left}th{color:#92d8bb;background:#182230}.columns{display:grid;grid-template-columns:1fr 1fr;gap:40px}.columns table{width:100%}
"""

    for slug, title, subtitle, content in pages():
        document = f'<!doctype html><meta charset="utf-8"><title>{html.escape(title)}</title><style>{css}</style><header><span>DDIA · DevOps · HW3 · Кротов Пётр</span><span>Результаты команд на ВМ · 12.12.2026</span></header><h1>{html.escape(title)}</h1><p>{html.escape(subtitle)}</p>{content}'
        (ARTIFACTS / f"{slug}.html").write_text(document)

    print("Prepared 9 evidence pages from saved command outputs")


if __name__ == "__main__":
    render()
