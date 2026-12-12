FROM maven:3.9-eclipse-temurin-8 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM apache/hadoop:3.3.6
COPY --from=build /src/target/part1-hadoop.jar /opt/jobs/part1-hadoop.jar
COPY init-hdfs.sh /opt/jobs/init-hdfs.sh