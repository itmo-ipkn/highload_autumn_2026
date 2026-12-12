FROM eclipse-temurin:21.0.10_7-jdk-jammy AS build
WORKDIR /workspace
COPY gradlew ./
COPY gradle/ gradle/
COPY redis/build.gradle.kts redis/settings.gradle.kts ./redis/
COPY redis/src/ redis/src/
RUN ./gradlew --no-daemon -p redis installDist

FROM eclipse-temurin:21.0.10_7-jre-jammy
COPY --from=build /workspace/redis/build/install/redis-lab/ /opt/redis-load/
ENTRYPOINT ["/opt/redis-load/bin/redis-lab"]
