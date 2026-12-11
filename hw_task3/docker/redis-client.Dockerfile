FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build libhiredis-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build --target redis_rate_limit

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends libhiredis1.1.0 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/build/redis_rate_limit /usr/local/bin/redis_rate_limit
ENTRYPOINT ["redis_rate_limit"]
