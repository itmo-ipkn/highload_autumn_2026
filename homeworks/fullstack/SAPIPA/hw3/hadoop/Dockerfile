FROM golang:1.26 AS build
WORKDIR /src
COPY src/ .
RUN CGO_ENABLED=0 go build -trimpath -o /generate-events generate.go
RUN g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -static -o /aggregate aggregate.cpp

FROM apache/hadoop:3.4.2-lean
USER root
RUN install -d -o hadoop /var/lib/hadoop/hdfs/name /var/lib/hadoop/hdfs/data /var/lib/hadoop/yarn
COPY conf/*.xml /opt/hadoop/etc/hadoop/
COPY --from=build /generate-events /aggregate /opt/hw3/
COPY --chmod=755 start-namenode seed-hdfs run-job /opt/hw3/
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_HEAPSIZE_MAX=512m \
    MALLOC_ARENA_MAX=4
USER hadoop
ENTRYPOINT []
