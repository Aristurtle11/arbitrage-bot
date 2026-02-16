FROM rust:1.88-bookworm AS builder
WORKDIR /src

COPY . .
RUN cargo build -p app --release

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /src/target/release/app /usr/local/bin/app

ENTRYPOINT ["/usr/local/bin/app"]
