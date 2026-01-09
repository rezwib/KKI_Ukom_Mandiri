FROM rustlang/rust:nightly-bullseye AS builder

ARG APP_NAME=rust-endpoint-template
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl1.1 libpq5 \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --bin ${APP_NAME}

# --- Runtime image ---
FROM debian:bullseye-slim AS runtime

ARG APP_NAME=rust-endpoint-template
ENV APP_NAME=${APP_NAME}
ENV RUST_LOG=info

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl1.1 libpq5 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m appuser

WORKDIR /app
COPY --from=builder /app/target/release/${APP_NAME} /usr/local/bin/${APP_NAME}

EXPOSE 3000
USER appuser

ENTRYPOINT ["/usr/local/bin/rust-endpoint-template"]
