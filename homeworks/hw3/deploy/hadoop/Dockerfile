FROM golang:1.26.4-alpine AS builder
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /events ./cmd/events

FROM apache/hadoop:3.4.1 AS hdfs
USER root
COPY deploy/hadoop/*-site.xml /opt/hadoop/etc/hadoop/
COPY scripts/hadoop-node.sh /usr/local/bin/hadoop-node
ENTRYPOINT ["bash", "/usr/local/bin/hadoop-node"]

FROM hdfs AS client
COPY --from=builder /events /usr/local/bin/events
COPY scripts/hadoop-client.sh /usr/local/bin/hadoop-client
ENTRYPOINT ["bash", "/usr/local/bin/hadoop-client"]
