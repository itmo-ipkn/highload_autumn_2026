FROM --platform=linux/amd64 apache/hadoop:3.4.1 AS dist
FROM eclipse-temurin:11-jdk-jammy
COPY --from=dist /opt/hadoop /opt/hadoop
ENV HADOOP_HOME=/opt/hadoop PATH="/opt/hadoop/bin:${PATH}"
WORKDIR /opt/hadoop
COPY core-site.xml hdfs-site.xml etc/hadoop/
COPY *.java /src/
RUN mkdir /classes && javac -cp "$(hadoop classpath --glob)" -d /classes /src/*.java && \
    jar cf /events.jar -C /classes .
COPY run.sh /run.sh
ENTRYPOINT ["bash", "/run.sh"]
