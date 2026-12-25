# Extract JVM libraries and scripts only. Run them on a native ARM64 or x86_64 JDK.
ARG DIST_PLATFORM=linux/amd64
FROM --platform=${DIST_PLATFORM} apache/hadoop:3.4.2 AS hadoop
FROM eclipse-temurin:11-jdk-jammy
ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH="/opt/hadoop/bin:${PATH}" HADOOP_HEAPSIZE_MAX=256
WORKDIR /opt/hadoop
COPY --from=hadoop /opt/hadoop/bin bin
COPY --from=hadoop /opt/hadoop/libexec libexec
COPY --from=hadoop /opt/hadoop/etc etc
COPY --from=hadoop /opt/hadoop/share/hadoop/common share/hadoop/common
COPY --from=hadoop /opt/hadoop/share/hadoop/hdfs share/hadoop/hdfs
COPY --from=hadoop /opt/hadoop/share/hadoop/mapreduce share/hadoop/mapreduce
COPY --from=hadoop /opt/hadoop/share/hadoop/yarn share/hadoop/yarn
COPY conf/ etc/hadoop/
COPY Generate.java init.sh /opt/lab/
RUN useradd --uid 10001 --create-home hadoop && \
    mkdir -p /data logs && chown hadoop:hadoop /data logs && \
    javac /opt/lab/Generate.java
USER hadoop
