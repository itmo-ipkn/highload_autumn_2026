#!/usr/bin/env python3
"""Build the ~1 minute screencast (docs/screencast.mp4) from recorded terminal output.

Every scene is real output of a command run against the running stacks (captured into
<cast_dir>/*.txt, the Redis load test with per-line timestamps into r2.json). The scenes are
replayed as a terminal session: command is typed, output appears, captions on top explain
what is on the screen. Frames are rendered with headless Firefox, the video with ffmpeg.

    python3 scripts/screencast.py <cast_dir> docs/screencast.mp4
"""
import concurrent.futures as cf
import html
import importlib.util
import json
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("term2png", os.path.join(HERE, "term2png.py"))
term2png = importlib.util.module_from_spec(spec)
spec.loader.exec_module(term2png)

W, H = 1920, 1080
VISIBLE = 39  # terminal lines that fit under the caption bar
PARTS = {"hadoop": ("1/3", "Hadoop · HDFS · MapReduce", "#a6e3a1"),
         "clickhouse": ("2/3", "ClickHouse", "#f9e2af"),
         "redis": ("3/3", "Redis · rate limiter", "#f38ba8")}


def section(text, start, end=None):
    lines = text.splitlines()
    i = next(n for n, l in enumerate(lines) if l.startswith(start))
    j = next((n for n, l in enumerate(lines) if end and l.startswith(end)), len(lines))
    return "\n".join(lines[i:j]).strip("\n")


def page(part, caption, cwd, cmd, body, t_total, t_now):
    num, title, color = PARTS[part]
    lines = body.split("\n") if body else []
    shown = lines[-(VISIBLE - 1):]
    progress = 100 * t_now / t_total
    term = (f'<span style="color:#89b4fa">{html.escape(cwd)} $</span> '
            f'<span style="color:#a6e3a1">{html.escape(cmd)}</span>')
    if shown:
        term += "\n" + term2png.ansi_to_html("\n".join(shown))
    return f"""<html><head><meta charset="utf-8"></head>
<body style="margin:0;width:{W}px;height:{H}px;background:#11111b;font-family:'Noto Sans',sans-serif;overflow:hidden">
<div style="height:86px;display:flex;align-items:center;padding:0 28px;gap:22px;background:#181825;border-bottom:2px solid {color}">
  <div style="font-size:30px;font-weight:700;color:{color};white-space:nowrap">Часть {num} · {html.escape(title)}</div>
  <div style="font-size:25px;color:#cdd6f4;line-height:1.25">{html.escape(caption)}</div>
</div>
<pre style="margin:0;padding:14px 26px;color:#cdd6f4;font:18.5px/24px 'JetBrains Mono','DejaVu Sans Mono',monospace;white-space:pre;overflow:hidden;height:{H - 86 - 34}px">{term}</pre>
<div style="position:absolute;left:0;bottom:0;height:6px;width:{progress:.2f}%;background:{color}"></div>
<div style="position:absolute;right:20px;bottom:12px;font-size:15px;color:#6c7086">HW3 · Баранцев А.В., M4126 · github.com/SweetMarine/highload-hw3-bigdata</div>
</body></html>"""


def scenes(d):
    rd = lambda f: open(os.path.join(d, f)).read().rstrip("\n")
    dn = rd("h3.txt")
    return [
        ("hadoop", "все сервисы подняты docker compose up; init-сервисы generator → hdfs-init → mapreduce отработали (exit 0)",
         "~/hw3/hadoop", "docker compose ps -a", rd("h0.txt"), 2.5),
        ("hadoop", "events.csv 220 МиБ в HDFS: 7 блоков по 32 МиБ, у каждого 3 реплики — на datanode-1, -2 и -3",
         "~/hw3/hadoop", "bash scripts/show-fsck.sh   # hdfs fsck -files -blocks -locations", rd("h1.txt"), 5.0),
        ("hadoop", "MapReduce: число событий и сумма amount по типам, битые строки — в Counter; combiner: в reducer 35 записей вместо 3,25 млн",
         "~/hw3/hadoop", "docker compose run --rm mapreduce bash /opt/jobs/scripts/compare.sh", rd("h2.txt"), 6.0),
        ("hadoop", "остановили datanode-3: через ~60 с NameNode считает его мёртвым, все блоки under-replicated (2 из 3), потерянных нет",
         "~/hw3/hadoop", "bash scripts/datanode-failure.sh datanode-3",
         section(dn, "##### [1]", "##### [3]"), 3.5),
        ("hadoop", "с упавшим DataNode файл читается целиком и MapReduce-задача отрабатывает с тем же результатом",
         "~/hw3/hadoop", "bash scripts/datanode-failure.sh datanode-3   # шаги 3-4",
         section(dn, "##### [3]", "##### [5]"), 3.5),
        ("hadoop", "datanode-3 вернулся: under-replicated = 0, у всех блоков снова по 3 реплики",
         "~/hw3/hadoop", "bash scripts/datanode-failure.sh datanode-3   # шаги 5-6",
         section(dn, "##### [5]"), 3.0),
        ("clickhouse", "clickhouse-server:25.8.33.6; events — 10 млн строк в 3 помесячных партициях; analyst_ro только читает, default — с паролем",
         "~/hw3/clickhouse", "bash scripts/show-setup.sh", "\n".join(l for l in rd("c1.txt").splitlines() if l.strip()), 5.5),
        ("clickhouse", "топ-10 пользователей по сумме покупок (запрос выполняет analyst_ro)",
         "~/hw3/clickhouse", "bash scripts/query.sh q2_top_buyers.sql", rd("c2.txt"), 3.5),
        ("clickhouse", "quantiles(0.5, 0.9, 0.99)(amount) по странам",
         "~/hw3/clickhouse", "bash scripts/query.sh q3_quantiles_by_country.sql", rd("c3.txt"), 3.5),
        ("clickhouse", "число событий по типам и часам (за один день) — суточный профиль",
         "~/hw3/clickhouse", "bash scripts/query.sh q1_pivot_one_day.sql", rd("c4.txt"), 3.0),
        ("redis", "redis 7.4.2: AOF включён, maxmemory 128 МБ, политика volatile-ttl; после рестарта данные на месте",
         "~/hw3/redis", "bash scripts/show-config.sh", rd("r1.txt"), 3.5),
        ("redis", "INCR + EXPIRE, лимит 20 запросов/с: 45 обычных клиентов проходят, 5 ботов упираются в лимит (×4)",
         "~/hw3/redis", "docker compose run --rm loadgen", json.load(open(os.path.join(d, "r2.json"))), None),
        ("redis", "3 генератора нагрузки одновременно: лимит общий — ни в одном окне не больше 20 разрешённых запросов",
         "~/hw3/redis", "bash scripts/distributed.sh   # --scale loadgen=3 + verify", rd("r3.txt"), 4.5),
    ]


def build_frames(d):
    frames = []  # (part, caption, cwd, cmd, body, duration)
    for part, caption, cwd, cmd, body, hold in scenes(d):
        frames.append((part, caption, cwd, cmd, "", 0.5))
        if isinstance(body, list):  # timed stream: [[t, line], ...], replayed 4x faster
            speed, step, shown = 4.0, 0.3, []
            t = 0.0
            for ts, line in body:
                if ts / speed - t >= step and shown:
                    frames.append((part, caption, cwd, cmd, "\n".join(shown), ts / speed - t))
                    t = ts / speed
                shown.append(line)
            frames.append((part, caption, cwd, cmd, "\n".join(shown), 3.5))
            continue
        lines = body.split("\n")
        chunks = 4 if len(lines) > 8 else 2
        for k in range(1, chunks):
            frames.append((part, caption, cwd, cmd, "\n".join(lines[:len(lines) * k // chunks]), 0.15))
        frames.append((part, caption, cwd, cmd, body, hold))
    return frames


def render(args):
    idx, html_text, out_dir = args
    prof = tempfile.mkdtemp(prefix=f"ff{idx}-", dir=out_dir)
    src = os.path.join(out_dir, f"f{idx:04d}.html")
    png = os.path.join(out_dir, f"f{idx:04d}.png")
    with open(src, "w") as f:
        f.write(html_text)
    for attempt in range(3):  # headless firefox occasionally crashes when several run at once
        r = subprocess.run(["firefox", "--headless", "--no-remote", "--profile", prof, "--window-size", f"{W},{H}",
                            "--screenshot", png, f"file://{src}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if r.returncode == 0 and os.path.exists(png):
            return png
    raise RuntimeError(f"failed to render frame {idx}")


def main():
    cast_dir, out = sys.argv[1], os.path.abspath(sys.argv[2])
    frames = build_frames(cast_dir)
    total = sum(f[5] for f in frames)
    print(f"{len(frames)} frames, {total:.1f} s")
    work = tempfile.mkdtemp(prefix="cast-")
    jobs, t = [], 0.0
    for i, (part, caption, cwd, cmd, body, dur) in enumerate(frames):
        jobs.append((i, page(part, caption, cwd, cmd, body, total, t + dur), work))
        t += dur
    with cf.ThreadPoolExecutor(max_workers=6) as ex:
        pngs = list(ex.map(render, jobs))
    concat = os.path.join(work, "list.txt")
    with open(concat, "w") as f:
        for png, fr in zip(pngs, frames):
            f.write(f"file '{png}'\nduration {fr[5]:.3f}\n")
        f.write(f"file '{pngs[-1]}'\n")
    subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-f", "concat", "-safe", "0", "-i", concat,
                    "-vf", "fps=30,format=yuv420p", "-c:v", "libx264", "-preset", "slow", "-crf", "24",
                    "-tune", "stillimage", "-movflags", "+faststart", out], check=True)
    print(f"saved {out}")


if __name__ == "__main__":
    main()
