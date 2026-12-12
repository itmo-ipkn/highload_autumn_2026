FROM --platform=linux/amd64 apache/hadoop:3.4.1 AS hadoop
FROM eclipse-temurin:11-jre-jammy AS java

FROM python:3.12.15-slim-bookworm
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=hadoop /opt/hadoop /opt/hadoop

ENV JAVA_HOME=/opt/java/openjdk \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH="/opt/hadoop/bin:/opt/java/openjdk/bin:${PATH}" \
    HADOOP_HEAPSIZE_MAX=320 \
    HADOOP_ROOT_LOGGER=WARN,console

# Only the Java classes and scripts are portable between amd64 and arm64.
RUN rm -rf /opt/hadoop/lib/native \
    && useradd --create-home --uid 10001 hadoop \
    && mkdir -p /data /opt/hadoop/logs /work \
    && chown hadoop:hadoop /data /opt/hadoop/logs /work
COPY core-site.xml hdfs-site.xml mapred-site.xml log4j.properties /opt/hadoop/etc/hadoop/
WORKDIR /work
COPY *.sh *.py ./
USER hadoop
