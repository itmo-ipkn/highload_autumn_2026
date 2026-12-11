FROM golang:1.25.5-bookworm AS builder
WORKDIR /src
COPY app/ ./
RUN go test ./... && CGO_ENABLED=0 go build -trimpath -o /events .

FROM apache/hadoop:3.4.1
USER root
RUN mkdir -p /opt/lab/conf && cp /opt/hadoop/etc/hadoop/log4j.properties /opt/lab/conf/
COPY --from=builder /events /opt/lab/events
COPY conf/ /opt/lab/conf/
COPY scripts/ /opt/lab/scripts/
ENV HADOOP_CONF_DIR=/opt/lab/conf
ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_HEAPSIZE=512
WORKDIR /opt/lab
ENTRYPOINT ["bash"]
