# apache/hadoop:3.4.1 ships JRE 8 only, so compile the Java MR classes in a JDK 8
# build stage using the Hadoop jars copied from the same base image.
FROM apache/hadoop:3.4.1 AS hadoop-base

FROM eclipse-temurin:8-jdk AS build
COPY --from=hadoop-base /opt/hadoop/share /opt/hadoop/share
WORKDIR /opt/hadoop-lab
COPY src/ src/
RUN mkdir -p classes && \
    CP=$(find /opt/hadoop/share -name '*.jar' | tr '\n' ':') && \
    javac -cp "$CP" -d classes $(find src -name '*.java') && \
    jar cf hadoop-lab.jar -C classes .

FROM hadoop-base
USER root
RUN mkdir -p /opt/hadoop-lab /data /reports /opt/hadoop/tmp \
             /opt/hadoop/data/namenode /opt/hadoop/data/datanode && \
    chown -R hadoop:hadoop /opt/hadoop-lab /data /reports /opt/hadoop/tmp /opt/hadoop/data

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/hadoop-lab/scripts:$PATH

COPY conf/ /opt/hadoop/etc/hadoop/
COPY scripts/ /opt/hadoop-lab/scripts/
COPY --from=build /opt/hadoop-lab/classes /opt/hadoop-lab/classes
COPY --from=build /opt/hadoop-lab/hadoop-lab.jar /opt/hadoop-lab/hadoop-lab.jar
RUN chmod +x /opt/hadoop-lab/scripts/*.sh

USER hadoop

WORKDIR /opt/hadoop-lab
