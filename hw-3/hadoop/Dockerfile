FROM --platform=linux/amd64 apache/hadoop:3.4.1 AS distribution
FROM eclipse-temurin:11-jdk-jammy

# Hadoop's Java implementation runs natively on both ARM64 and AMD64.
# Architecture-specific native libraries from the distribution are not needed.
COPY --from=distribution /opt/hadoop /opt/hadoop
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH
WORKDIR /opt/lab
COPY Events.java Generate.java *.sh ./
RUN mkdir classes && javac -cp "$(hadoop classpath)" -d classes Events.java Generate.java \
    && jar cf events.jar -C classes .
