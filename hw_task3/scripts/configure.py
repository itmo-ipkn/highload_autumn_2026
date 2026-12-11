#!/usr/bin/env python3
"""Заменяет GENERATE_LOCALLY в .env на случайные пароли."""

import os
import secrets
import sys

ENV_PATH = ".env"


def main() -> int:
    if not os.path.exists(ENV_PATH):
        print(f"нет {ENV_PATH}: выполни cp .env.example .env", file=sys.stderr)
        return 1
    with open(ENV_PATH, encoding="utf-8") as f:
        lines = f.readlines()
    for i, line in enumerate(lines):
        key, sep, value = line.strip().partition("=")
        if sep and value == "GENERATE_LOCALLY":
            lines[i] = f"{key}={secrets.token_hex(24)}\n"
    with open(ENV_PATH, "w", encoding="utf-8") as f:
        f.writelines(lines)
    os.chmod(ENV_PATH, 0o600)
    print("пароли записаны в .env")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())