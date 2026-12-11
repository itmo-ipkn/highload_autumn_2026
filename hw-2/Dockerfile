FROM rust:1.96-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY src ./src
RUN cargo build --release --locked
FROM debian:bookworm-slim
COPY --from=build /src/target/release/hw2-events /usr/local/bin/
ENTRYPOINT ["hw2-events"]
