FROM docker.io/library/ubuntu:24.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       build-essential ca-certificates cmake curl git ninja-build pkg-config \
    && curl --fail --location --retry 2 --output /tmp/userver-deps \
       https://raw.githubusercontent.com/userver-framework/userver/v3.3/scripts/docs/en/deps/ubuntu-24.04.md \
    && xargs apt-get install -y --no-install-recommends < /tmp/userver-deps \
    && rm -rf /tmp/userver-deps /var/lib/apt/lists/*

RUN git clone --depth 1 --branch v3.3 https://github.com/userver-framework/userver.git /opt/userver \
    && test "$(git -C /opt/userver rev-parse HEAD)" = bc28ce484277f8159ffc48bd27116a91d9e3fa6d

WORKDIR /app
COPY CMakeLists.txt main.cpp ./
RUN --mount=type=cache,target=/root/.cache/ccache \
    cmake -S . -B /tmp/build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      '-DCMAKE_CXX_FLAGS_RELEASE=-O2 -DNDEBUG' \
    && cmake --build /tmp/build --target leaderboard --parallel 2 \
    && install /tmp/build/leaderboard /usr/local/bin/leaderboard \
    && rm -rf /tmp/build

COPY static_config.yaml redis-settings.json ./

USER 10001:10001
ENTRYPOINT ["/usr/local/bin/leaderboard", "--config", "/app/static_config.yaml"]
