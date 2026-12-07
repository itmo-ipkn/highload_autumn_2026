# syntax=docker/dockerfile:1.7

FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build

FROM scratch
COPY --from=build /src/build/gen_csv /gen_csv
COPY --from=build /src/build/mapper /mapper
COPY --from=build /src/build/reducer /reducer