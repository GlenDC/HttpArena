FROM rust:1.100-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake libclang-dev protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock build.rs benchmark.proto ./
RUN mkdir src && echo "fn main() {}" > src/main.rs && \
    cargo build --release --locked && \
    cargo clean --release -p httparena-rama && rm -rf src
COPY templates ./templates
COPY src ./src
RUN cargo build --release --locked

FROM debian:trixie-slim AS runtime
COPY --from=build /app/target/release/httparena-rama /server
EXPOSE 8080 8081 8082 8443 8443/udp
CMD ["/server"]

FROM runtime AS tuned
ENV RAMA_TUNED=1

FROM runtime AS standard
