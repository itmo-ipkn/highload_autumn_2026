FROM eclipse-temurin:17-jdk-alpine
WORKDIR /opt/loadtest
COPY src/ src/
RUN javac -d classes $(find src -name '*.java') && rm -rf src
ENTRYPOINT ["java", "-cp", "/opt/loadtest/classes", "com.example.redis.LoadTest"]
