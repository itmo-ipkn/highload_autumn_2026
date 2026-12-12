#!/usr/bin/env python3
"""Render terminal output (with ANSI colors) into a PNG that looks like a terminal window.

    some-command | python3 scripts/term2png.py docs/img/out.png "$ some-command" ["window title"]

Uses headless Firefox for rendering (firefox --screenshot).
"""
import html
import os
import re
import subprocess
import sys
import tempfile

PALETTE = {30: "#45475a", 31: "#f38ba8", 32: "#a6e3a1", 33: "#f9e2af", 34: "#89b4fa",
           35: "#f5c2e7", 36: "#94e2d5", 37: "#bac2de", 90: "#6c7086", 91: "#f38ba8",
           92: "#a6e3a1", 93: "#f9e2af", 94: "#89b4fa", 95: "#f5c2e7", 96: "#94e2d5", 97: "#ffffff"}
SGR = re.compile(r"\x1b\[([0-9;]*)m")
OTHER_ESC = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
# lines matching these get highlighted even without ANSI colors
HIGHLIGHT = [
    (re.compile(r"^(#####|###|====) .*"), "#f9e2af", True),
    (re.compile(r".*(HEALTHY|completed successfully|OK:|identical: YES).*"), "#a6e3a1", False),
    (re.compile(r".*(Under-replicated blocks:\s+[1-9]|Under replicated|Dead datanodes|CORRUPT|VIOLATION|ACCESS_DENIED|QUOTA_EXCEEDED|denied ->|docker compose stop).*"), "#f38ba8", False),
    (re.compile(r".*(docker compose start).*"), "#a6e3a1", False),
]
# tokens inside a line (applied to escaped html of lines that were not highlighted as a whole)
INLINE = [
    (re.compile(r"(allowed(/s)?\s*[=:]\s*[\d,]+(\s*\(\s*[\d.]+%\))?|&lt;= \d+ OK|\bOK\b|\bYES\b)"), "#a6e3a1"),
    (re.compile(r"(rejected(/s)?\s*[=:]\s*[\d,]+(\s*\(\s*[\d.]+%\))?|Live_repl=[12]\b|live=[0-2]\b)"), "#f38ba8"),
    (re.compile(r"(Live_repl=3|live=3)"), "#a6e3a1"),
]


def inline(s: str) -> str:
    for rx, color in INLINE:
        s = rx.sub(lambda m: f'<span style="color:{color}">{m.group(0)}</span>', s)
    return s


def ansi_to_html(text: str) -> str:
    out = []
    for line in text.splitlines():
        line = OTHER_ESC.sub("", line.replace("\r", ""))
        if "\x1b[" not in line:
            for rx, color, bold in HIGHLIGHT:
                if rx.match(line):
                    w = "font-weight:bold;" if bold else ""
                    out.append(f'<span style="color:{color};{w}">{html.escape(line)}</span>')
                    break
            else:
                out.append(inline(html.escape(line)))
            continue
        pos, open_span, buf = 0, False, []
        for m in SGR.finditer(line):
            buf.append(html.escape(line[pos:m.start()]))
            pos = m.end()
            codes = [int(c) for c in m.group(1).split(";") if c] or [0]
            if open_span:
                buf.append("</span>")
                open_span = False
            style = []
            for c in codes:
                if c in PALETTE:
                    style.append(f"color:{PALETTE[c]}")
                elif c == 1:
                    style.append("font-weight:bold;color:#ffffff")
                elif c == 2:
                    style.append("opacity:.6")
            if style:
                buf.append(f'<span style="{";".join(style)}">')
                open_span = True
        buf.append(html.escape(line[pos:]))
        if open_span:
            buf.append("</span>")
        out.append("".join(buf))
    return "\n".join(out)


def main() -> None:
    out_png = os.path.abspath(sys.argv[1])
    cmd = sys.argv[2] if len(sys.argv) > 2 else ""
    title = sys.argv[3] if len(sys.argv) > 3 else ""
    text = sys.stdin.read().rstrip("\n")
    body = ansi_to_html(text)
    lines = text.count("\n") + 1 + (1 if cmd else 0)
    longest = max((len(OTHER_ESC.sub("", SGR.sub("", l))) for l in text.splitlines()), default=80)
    longest = max(longest, len(cmd) + 2, 60)
    width = min(max(int(longest * 8.45) + 48, 700), 2400)
    height = lines * 19 + 32 + 34 + 16
    page = f"""<html><head><meta charset="utf-8"></head>
<body style="margin:0;background:#11111b">
<div style="margin:8px;border-radius:10px;overflow:hidden;background:#1e1e2e;box-shadow:0 0 0 1px #313244">
 <div style="height:30px;background:#181825;display:flex;align-items:center;padding-left:12px;gap:8px;
             font:13px sans-serif;color:#a6adc8">
  <span style="width:12px;height:12px;border-radius:6px;background:#f38ba8;display:inline-block"></span>
  <span style="width:12px;height:12px;border-radius:6px;background:#f9e2af;display:inline-block"></span>
  <span style="width:12px;height:12px;border-radius:6px;background:#a6e3a1;display:inline-block"></span>
  <span style="margin-left:12px">{html.escape(title)}</span>
 </div>
 <pre style="margin:0;padding:12px 16px;color:#cdd6f4;font:14px/19px 'JetBrains Mono','DejaVu Sans Mono','Noto Sans Mono',monospace;white-space:pre">"""
    if cmd:
        page += f'<span style="color:#89b4fa">$</span> <span style="color:#a6e3a1">{html.escape(cmd)}</span>\n'
    page += body + "</pre></div></body></html>"
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "t.html")
        with open(src, "w") as f:
            f.write(page)
        subprocess.run(["firefox", "--headless", "--no-remote", "--profile", tmp,
                        "--window-size", f"{width},{height}", "--screenshot", out_png, f"file://{src}"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    print(f"saved {out_png} ({width}x{height})")


if __name__ == "__main__":
    main()
