# ---- builder ----
FROM rust:1.82-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bin axon-runtime

# ---- runtime (distroless, non-root) ----
FROM gcr.io/distroless/cc-debian12:nonroot
WORKDIR /app
COPY --from=builder /app/target/release/axon-runtime /usr/local/bin/axon-runtime
ENV AXON_HOST=0.0.0.0 AXON_PORT=8080
EXPOSE 8080
USER nonroot
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD ["axon-runtime", "--healthcheck"]
ENTRYPOINT ["axon-runtime"]
