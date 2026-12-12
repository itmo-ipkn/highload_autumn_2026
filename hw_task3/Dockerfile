FROM ghcr.io/apache/hadoop:3.4.3

USER root

RUN command -v python3 >/dev/null 2>&1 || \
    (apt-get update && \
    apt-get install -y --no-install-recommends python3 && \
    rm -rf /var/lib/apt/lists/*)

WORKDIR /app