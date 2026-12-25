FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /work
COPY pom.xml .
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package && cd target && jar xf items.jar BOOT-INF/lib

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY --from=build /work/target/BOOT-INF/lib lib
COPY --from=build /work/target/classes classes
USER 10001
ENTRYPOINT ["java", "-Xmx192m", "-cp", "classes:lib/*", "itmo.highload.items.ItemsApplication"]
