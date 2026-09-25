# syntax=docker/dockerfile:1
#
# The `sewers` binary (with the web UI embedded) on Debian slim, with `sh`
# and coreutils for process tasks. Build: `docker build -t sewers .`
#
# Behind a TLS-intercepting proxy, pass its CA as a build secret:
#   docker build --secret id=ca,src=proxy-ca.pem …

FROM node:22-bookworm-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm \
    --mount=type=secret,id=ca,required=false \
    if [ -f /run/secrets/ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/ca; fi; \
    npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM rust:1.98-slim-bookworm AS build
WORKDIR /src
# Use the image's toolchain rather than installing rust-toolchain.toml's
# extra components (clippy, rustfmt), which a build doesn't need.
ENV RUSTUP_TOOLCHAIN=1.98.0 \
    CARGO_PROFILE_RELEASE_DEBUG=false
COPY . .
# The UI, embedded into the binary by sewers-api's build script.
COPY --from=web /web/build web/build
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    --mount=type=secret,id=ca,required=false \
    if [ -f /run/secrets/ca ]; then \
        export CARGO_HTTP_CAINFO=/run/secrets/ca SSL_CERT_FILE=/run/secrets/ca; \
    fi; \
    cargo build --release --locked -p sewers \
    && cp target/release/sewers /usr/local/bin/sewers

FROM debian:bookworm-slim
# CA roots for object stores (S3, GCS, Azure), from the build image.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/local/bin/sewers /usr/local/bin/sewers
RUN useradd --system --create-home --home-dir /data sewers \
    # Mount point for a log volume shared between containers (volumes take
    # the ownership of the directory they are mounted over).
    && mkdir -p /var/lib/sewers/logs && chown sewers /var/lib/sewers/logs
USER sewers
WORKDIR /data
ENV SEWERS_DB=/data/sewers.redb \
    SEWERS_LOGS=/data/logs
EXPOSE 8080
ENTRYPOINT ["sewers"]
CMD ["--help"]
