FROM apache/hadoop:3.3.6

USER root
# python3 нужен для Hadoop Streaming (mapper/combiner/reducer на Python)
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
USER hadoop
