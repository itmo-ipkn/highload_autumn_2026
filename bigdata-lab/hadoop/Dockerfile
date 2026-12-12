FROM eclipse-temurin:17.0.18_8-jdk-jammy AS build
WORKDIR /workspace
COPY gradlew build.gradle.kts settings.gradle.kts ./
COPY gradle/ gradle/
COPY src/ src/
RUN ./gradlew --no-daemon installDist

FROM apache/hadoop:3.5.0
COPY --from=build /workspace/build/install/bigdata-lab/ /opt/generator/
COPY hadoop/init.sh /opt/init-hdfs.sh
