FROM apache/hadoop:3.3.6

USER root
# apache/hadoop:3.3.6 — linux/amd64-only; на ARM-хосте всё исполняется под эмуляцией,
# где yum/rpm сегфолтится. Поэтому пакетный менеджер не используем вовсе:
# распаковываем переносимую сборку CPython (цель сборки — glibc 2.17+,
# так что она работает и на CentOS Stream 8 с glibc 2.28).
RUN command -v curl >/dev/null || { echo 'curl not found in base image'; exit 1; }; \
    curl -fsSL \
      "https://github.com/astral-sh/python-build-standalone/releases/download/20240726/cpython-3.11.9%2B20240726-x86_64-unknown-linux-gnu-install_only.tar.gz" \
      | tar -xz -C /opt \
    && ln -s /opt/python/bin/python3 /usr/local/bin/python3
