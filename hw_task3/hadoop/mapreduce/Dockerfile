# Compile the MapReduce job against the exact Hadoop jars shipped in the runtime image,
# then put the jar and helper scripts into a Hadoop client image.
FROM apache/hadoop:3.4.1 AS hadoop

FROM maven:3.9-eclipse-temurin-8 AS build
COPY --from=hadoop /opt/hadoop/share/hadoop /hadoop
COPY mapreduce/src /build/src
WORKDIR /build
RUN mkdir classes \
 && javac -source 8 -target 8 -encoding UTF-8 \
      -cp "/hadoop/common/*:/hadoop/common/lib/*:/hadoop/mapreduce/*:/hadoop/hdfs/*" \
      -d classes $(find src -name '*.java') \
 && jar cfe eventstats.jar hw3.EventStats -C classes .

FROM apache/hadoop:3.4.1
COPY --from=build /build/eventstats.jar /opt/jobs/eventstats.jar
COPY scripts/ /opt/jobs/scripts/
