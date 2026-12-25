FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /work
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies
COPY *.java ./
RUN javac -cp "target/dependency/*" *.java

FROM eclipse-temurin:21-jre-jammy
WORKDIR /work
COPY --from=build /work/target/dependency lib
COPY --from=build /work/*.class ./
USER 10001
ENTRYPOINT ["java", "-cp", ".:lib/*", "RedisLoad"]
