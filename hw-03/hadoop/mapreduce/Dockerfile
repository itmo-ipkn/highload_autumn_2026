# В образе apache/hadoop только JRE 8, поэтому задача компилируется на отдельной стадии с JDK
# против jar-файлов Hadoop из того же образа (--release 8: байткод под Java 8).
FROM apache/hadoop:3.4.1 AS hadoop

FROM --platform=$BUILDPLATFORM eclipse-temurin:21-jdk AS build
COPY --from=hadoop /opt/hadoop/share/hadoop /hadoop
COPY EventStats.java /src/EventStats.java
RUN mkdir /classes \
 && javac --release 8 -d /classes \
      -cp "/hadoop/common/*:/hadoop/common/lib/*:/hadoop/mapreduce/*" /src/EventStats.java \
 && jar cf /eventstats.jar -C /classes .

FROM apache/hadoop:3.4.1
COPY --from=build /eventstats.jar /opt/job/eventstats.jar
