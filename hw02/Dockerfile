FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /work
COPY pom.xml .
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY --from=build /work/target/dependency lib
COPY --from=build /work/target/classes classes
USER 70:70
ENTRYPOINT ["sh", "-ec", "exec java -Xmx128m -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp 'classes:lib/*' itmo.highload.events.$1", "run"]
