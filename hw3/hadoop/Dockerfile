FROM maven:3.9.9-eclipse-temurin-21 AS builder

WORKDIR /app

COPY pom.xml .

RUN mvn -B -ntp dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/app/lib

COPY src ./src

RUN mvn -B -ntp package

FROM eclipse-temurin:21-jre-jammy

WORKDIR /app

COPY --from=builder /app/lib ./lib

COPY --from=builder /app/target/hw3-1.0-SNAPSHOT.jar app.jar

ENTRYPOINT [ "java", "-Xmx768m", "-cp", "app.jar:lib/*", "itmo.ddia.Main" ]
