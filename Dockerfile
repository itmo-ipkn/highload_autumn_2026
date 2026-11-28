# Runtime image already contains Java 21 (same JDK as the Gradle build).
# Application classes are built on the host with ./gradlew installDist (see README/build.sh),
# so `docker compose up --build` does not need to download an extra build image.
FROM apache/kafka:3.9.1
COPY build/install/fib-hw2/lib/ /app/lib/
WORKDIR /app
