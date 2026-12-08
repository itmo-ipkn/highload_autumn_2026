# syntax=docker/dockerfile:1.7

FROM ubuntu:24.04 AS build
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    apt-get update && apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build

FROM apache/hadoop:3.5.0
COPY --from=build /src/build/mapper /opt/tools/mapper
COPY --from=build /src/build/reducer /opt/tools/reducer
COPY --from=build /src/build/gen_csv /opt/tools/gen_csv