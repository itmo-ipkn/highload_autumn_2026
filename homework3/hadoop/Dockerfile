FROM docker.io/library/ubuntu:24.04 AS distribution

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    case "$(dpkg --print-architecture)" in \
      amd64) \
        archive=hadoop-3.4.3.tar.gz; \
        sha512=e25be7e57b4d3c5bfe83895844321a21d6cf7331266d524d8983c27cf484e576c3d79b3b60d590f8cddecf16229d0e232de2491b1b61b362ee7d67072c7290e1 ;; \
      arm64) \
        archive=hadoop-3.4.3-aarch64.tar.gz; \
        sha512=2f5c1719b801eedecc5bbed0d4c6d61d7c4850dbb5944fb79da24474f694cb5d0f00b07d1b54cade83f6ca492e1697225f47737cc1a4478ca04102062cf314d5 ;; \
      *) echo 'Hadoop build supports linux/amd64 and linux/arm64' >&2; exit 1 ;; \
    esac; \
    curl --fail --location --retry 2 --connect-timeout 20 --output "/tmp/$archive" \
      "https://dlcdn.apache.org/hadoop/common/hadoop-3.4.3/$archive" \
      || curl --fail --location --retry 2 --connect-timeout 20 --output "/tmp/$archive" \
      "https://archive.apache.org/dist/hadoop/common/hadoop-3.4.3/$archive"; \
    printf '%s  %s\n' "$sha512" "/tmp/$archive" | sha512sum -c -; \
    mkdir -p /opt/hadoop; \
    tar -xf "/tmp/$archive" -C /opt/hadoop --strip-components=1; \
    rm "/tmp/$archive"

FROM docker.io/library/ubuntu:24.04 AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && ln -s "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" /opt/java \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/opt/java \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_HEAPSIZE_MAX=384 \
    PATH=/opt/hadoop/bin:$PATH

COPY --from=distribution /opt/hadoop/ /opt/hadoop/
COPY conf/core-site.xml conf/hdfs-site.xml /opt/hadoop/etc/hadoop/
COPY entrypoint.sh /usr/local/bin/hadoop-entrypoint
RUN chmod +x /usr/local/bin/hadoop-entrypoint

ENTRYPOINT ["/usr/local/bin/hadoop-entrypoint"]

FROM runtime AS client

RUN apt-get update \
    && apt-get install -y --no-install-recommends g++ \
    && rm -rf /var/lib/apt/lists/*

COPY streaming/ /tmp/streaming/
RUN set -e; \
    for program in generator mapper aggregate; do \
      g++ -std=c++20 -O2 -Wall -Wextra -Wpedantic "/tmp/streaming/$program.cpp" \
        -o "/usr/local/bin/events-$program"; \
    done; \
    install /tmp/streaming/init.sh /usr/local/bin/hdfs-init; \
    install /tmp/streaming/mapreduce.sh /usr/local/bin/events-mapreduce; \
    install /tmp/streaming/smoke.sh /usr/local/bin/hadoop-streaming-smoke; \
    install -D -m 644 /tmp/streaming/sample.txt /usr/local/share/ddia-hw3/sample.txt; \
    rm -rf /tmp/streaming
