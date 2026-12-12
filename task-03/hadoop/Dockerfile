FROM apache/hadoop:3.4.1 AS distribution

FROM eclipse-temurin:11.0.26_4-jre-jammy

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 curl tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 hadoop \
    && useradd --uid 1000 --gid hadoop --create-home hadoop

COPY --from=distribution /opt/hadoop /opt/hadoop

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/work/hadoop/conf \
    HADOOP_LOG_DIR=/data/logs \
    HADOOP_MAPRED_HOME=/opt/hadoop \
    HADOOP_COMMON_HOME=/opt/hadoop \
    HADOOP_HDFS_HOME=/opt/hadoop \
    HADOOP_YARN_HOME=/opt/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH

WORKDIR /work
ENTRYPOINT ["/usr/bin/tini", "--", "/bin/bash", "/work/hadoop/start.sh"]
