FROM --platform=$BUILDPLATFORM node:24.24.0-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202 AS console
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/index.html web/tsconfig.json web/vite.config.ts ./
COPY web/src ./src
RUN npm run build

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS builder

ARG TARGETARCH
ENV CARGO_HOME=/usr/local/cargo \
    RUSTUP_HOME=/usr/local/rustup \
    PATH=/usr/local/cargo/bin:$PATH
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential ca-certificates cmake curl pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY rust-toolchain.toml ./
RUN --mount=type=secret,id=build_ca set -eu; \
    if [ -f /run/secrets/build_ca ]; then \
        export CURL_CA_BUNDLE=/run/secrets/build_ca SSL_CERT_FILE=/run/secrets/build_ca; \
    fi; \
    case "$TARGETARCH" in \
        amd64) rust_arch=x86_64; checksum=4acc9acc76d5079515b46346a485974457b5a79893cfb01112423c89aeb5aa10 ;; \
        arm64) rust_arch=aarch64; checksum=9732d6c5e2a098d3521fca8145d826ae0aaa067ef2385ead08e6feac88fa5792 ;; \
        *) echo 'Supported targets are linux/amd64 and linux/arm64' >&2; exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --location \
        "https://static.rust-lang.org/rustup/archive/1.29.0/${rust_arch}-unknown-linux-gnu/rustup-init" \
        --output /tmp/rustup-init; \
    echo "$checksum  /tmp/rustup-init" | sha256sum --check; \
    chmod +x /tmp/rustup-init; \
    /tmp/rustup-init -y --no-modify-path --profile minimal --default-toolchain none; \
    rm /tmp/rustup-init; \
    cargo --version

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY vendor/ntex-amqp ./vendor/ntex-amqp
RUN --mount=type=secret,id=build_ca \
    --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/build/target,sharing=locked set -eu; \
    if [ -f /run/secrets/build_ca ]; then \
        export CARGO_HTTP_SSL_CAINFO=/run/secrets/build_ca \
            CARGO_HTTP_PROXY_CAINFO=/run/secrets/build_ca SSL_CERT_FILE=/run/secrets/build_ca; \
    fi; \
    cargo build --release --locked --features amqp; \
    install -m 0755 target/release/spool target/release/spoolctl /usr/local/bin/

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 spool \
    && useradd --uid 10001 --gid 10001 --home-dir /var/lib/spool --no-create-home --shell /usr/sbin/nologin spool \
    && install -d -o 10001 -g 10001 -m 0750 /var/lib/spool

COPY --from=builder /usr/local/bin/spool /usr/local/bin/spoolctl /usr/local/bin/
COPY --from=console /web/dist /usr/local/share/spool/admin
COPY LICENSE /usr/share/licenses/spool/LICENSE
COPY vendor/ntex-amqp/LICENSE-APACHE vendor/ntex-amqp/LICENSE-MIT /usr/share/licenses/spool/ntex-amqp/
LABEL org.opencontainers.image.title="SPOOL" \
      org.opencontainers.image.description="Persistent message broker for queues and topic subscriptions" \
      org.opencontainers.image.source="https://github.com/stecklum/spool" \
      org.opencontainers.image.licenses="MIT"
ENV SPOOL_BROKER_DB=/var/lib/spool/spool.db \
    SPOOL_ADMIN_ASSETS=/usr/local/share/spool/admin
USER 10001:10001
WORKDIR /var/lib/spool
EXPOSE 3000 3001
ENTRYPOINT ["/usr/local/bin/spool"]
CMD ["--container-defaults"]
