# Multi-stage build for phlo-catalog (amd64 + arm64)
FROM rust:1.100-alpine AS builder

RUN apk add --no-cache musl-dev

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY src ./src

RUN cargo build --release --locked --bin phlo-catalog

FROM alpine:3.21

RUN apk add --no-cache ca-certificates wget \
    && adduser -D -u 10001 phlo

COPY --from=builder /build/target/release/phlo-catalog /usr/local/bin/phlo-catalog

USER 10001
EXPOSE 8085

HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
    CMD wget -qO- http://127.0.0.1:8085/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/phlo-catalog"]
CMD ["serve"]
