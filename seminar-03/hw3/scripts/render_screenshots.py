#!/usr/bin/env python3
"""Render the captured command output into terminal-like PNG screenshots.

Each file in screenshots/raw/ is a plain text transcript: the command line that
was actually run (prefixed with `$ `) followed by its real output. The script
splits the transcript into blocks marked with `### SCREENSHOT n` and writes one
PNG per block. Nothing is invented: the PNGs contain exactly the captured text.
"""
import os
import re
import sys

from PIL import Image, ImageDraw, ImageFont

RAW_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "screenshots", "raw")
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "screenshots")

FONT_PATH = os.path.join("C:", os.sep, "Windows", "Fonts", "consola.ttf")
FONT_SIZE = 16
LINE_HEIGHT = 22
WIDTH = 1180
MARGIN = 24

BG = (24, 26, 28)
FG = (232, 236, 240)
ACCENT = (110, 190, 255)
DIM = (140, 148, 156)


def wrap(text, limit):
    if len(text) <= limit:
        return [text]
    words = text.split(" ")
    lines = []
    current = ""
    for word in words:
        if len(current) + len(word) + 1 > limit:
            lines.append(current)
            current = word
        else:
            current = (current + " " + word).strip()
    if current:
        lines.append(current)
    return lines


def render(block, out_path):
    limit = int((WIDTH - 2 * MARGIN) / (FONT_SIZE * 0.60))
    lines = []
    for raw_line in block.splitlines():
        lines.extend(wrap(raw_line, limit))

    height = MARGIN * 2 + len(lines) * LINE_HEIGHT + 34
    image = Image.new("RGB", (WIDTH, height), BG)
    draw = ImageDraw.Draw(image)
    font = ImageFont.truetype(FONT_PATH, FONT_SIZE)
    small = ImageFont.truetype(FONT_PATH, FONT_SIZE - 2)

    y = MARGIN
    for line in lines:
        if line.startswith("###"):
            draw.text((MARGIN, y), line, fill=ACCENT, font=small)
        elif line.startswith("$ "):
            draw.text((MARGIN, y), line, fill=ACCENT, font=font)
        elif line.startswith("$"):
            draw.text((MARGIN, y), line, fill=FG, font=font)
        else:
            draw.text((MARGIN, y), line, fill=FG, font=font)
        y += LINE_HEIGHT

    image.save(out_path)
    return out_path


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    if not os.path.isdir(RAW_DIR):
        sys.exit("no raw transcripts in %s" % RAW_DIR)

    written = 0
    for name in sorted(os.listdir(RAW_DIR)):
        # Only the three demo transcripts are rendered (3 blocks each = 9 PNGs).
        # The other raw files are the evidence transcripts referenced from the README.
        if not re.fullmatch(r"part[123]\.txt", name):
            continue
        path = os.path.join(RAW_DIR, name)
        text = open(path, "r", encoding="utf-8", errors="replace").read()
        blocks = [b for b in text.split("### SCREENSHOT") if b.strip()]
        if not blocks:
            blocks = [text]
        prefix = name[:-4]
        for index, block in enumerate(blocks, start=1):
            body = ("### SCREENSHOT " + block).strip()
            out = os.path.join(OUT_DIR, "%s_%02d.png" % (prefix, index))
            render(body, out)
            written += 1
            print("wrote %s" % out)
    print("%d screenshots" % written)


if __name__ == "__main__":
    main()
