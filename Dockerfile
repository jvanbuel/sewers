# syntax=docker/dockerfile:1
#
# The `sewers` binary (with the web UI embedded) on Debian slim, with `sh`
# and coreutils for process tasks, and the Kubernetes and Docker plugins
# with the `kubectl` and `docker` CLIs they drive. Build:
#
#   docker build -t sewers .                    # the default image
#   docker build --target full -t sewers:full . # + Python, Node and the SDKs,
#                                               #   to load DAG programs
#
# Behind a TLS-intercepting proxy, pass its CA as a build secret:
#   docker build --secret id=ca,src=proxy-ca.pem …

# Set by BuildKit to the platform built for (amd64, arm64).
ARG TARGETARCH

FROM node:22-bookworm-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm \
    --mount=type=secret,id=ca,required=false \
    if [ -f /run/secrets/ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/ca; fi; \
    npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build
# The TypeScript SDK, compiled (Node doesn't strip types under node_modules).
COPY sdk/typescript /sdk/typescript
RUN cd /sdk/typescript && /web/node_modules/.bin/tsc -p .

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
    cargo build --release --locked -p sewers -p sewers-runner-k8s -p sewers-runner-docker \
    && cp target/release/sewers /usr/local/bin/sewers \
    && mkdir -p /plugins \
    && cp target/release/sewers-runner-k8s target/release/sewers-runner-docker /plugins/

# The CLIs the plugins drive: pinned, checked, per architecture. When
# changing a version, change its checksums (from dl.k8s.io's `.sha256`
# files, and `sha256sum` of the docker tarball).
FROM debian:bookworm-slim AS tools-amd64
ADD --checksum=sha256:65691ff77eb6fa44c908b77a1082c9f092c3b9733b5cefabec0d1104890e21a8 \
    https://dl.k8s.io/release/v1.37.1/bin/linux/amd64/kubectl /out/usr/local/bin/kubectl
ADD --checksum=sha256:d8db66739d2e28d4933786d73e918d9be643a67fbd835db1bf740d650a259e70 \
    https://download.docker.com/linux/static/stable/x86_64/docker-29.8.1.tgz /tmp/docker.tgz

FROM debian:bookworm-slim AS tools-arm64
ADD --checksum=sha256:ff749f4b78d9c4f1ec87307df9b50119ed819e2094aa9810cb9acffc3286c8c7 \
    https://dl.k8s.io/release/v1.37.1/bin/linux/arm64/kubectl /out/usr/local/bin/kubectl
ADD --checksum=sha256:667395fbffab52901b80181dfbb39ea76da2fbd7642c4fbddd24e42146b07b48 \
    https://download.docker.com/linux/static/stable/aarch64/docker-29.8.1.tgz /tmp/docker.tgz

FROM tools-${TARGETARCH} AS tools
RUN chmod +x /out/usr/local/bin/kubectl \
    && tar -xzf /tmp/docker.tgz -C /tmp docker/docker \
    && mv /tmp/docker/docker /out/usr/local/bin/docker

# Everything the images add to their base.
FROM scratch AS files
# CA roots for object stores (S3, GCS, Azure), from the build image.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/local/bin/sewers /usr/local/bin/sewers
COPY --from=build /plugins/ /usr/local/lib/sewers/plugins/
COPY --from=tools /out/ /

FROM debian:bookworm-slim AS runtime
COPY --from=files / /
RUN useradd --system --create-home --home-dir /data sewers \
    # Mount point for a log volume shared between containers (volumes take
    # the ownership of the directory they are mounted over).
    && mkdir -p /var/lib/sewers/logs && chown sewers /var/lib/sewers/logs
USER sewers
WORKDIR /data
ENV SEWERS_DB=/data/sewers.redb \
    SEWERS_LOGS=/data/logs \
    SEWERS_PLUGIN_DIR=/usr/local/lib/sewers/plugins
EXPOSE 8080
ENTRYPOINT ["sewers"]
CMD ["--help"]

# The same on the official Python image (Debian slim too), with Node 22 and
# the SDKs, so `serve`, `validate` and `push` can load DAG programs (`.py`,
# `.ts`).
FROM python:3.12-slim-bookworm AS full
COPY --from=files / /
COPY --from=web /usr/local/bin/node /usr/local/bin/node
COPY sdk/python/src/sewers /usr/local/lib/python3.12/site-packages/sewers
# In /node_modules, which Node finds from any directory.
COPY --from=web /sdk/typescript/package.json /node_modules/@sewers/sdk/package.json
COPY --from=web /sdk/typescript/dist /node_modules/@sewers/sdk/dist
RUN useradd --system --create-home --home-dir /data sewers \
    && mkdir -p /var/lib/sewers/logs && chown sewers /var/lib/sewers/logs
USER sewers
WORKDIR /data
ENV SEWERS_DB=/data/sewers.redb \
    SEWERS_LOGS=/data/logs \
    SEWERS_PLUGIN_DIR=/usr/local/lib/sewers/plugins
EXPOSE 8080
ENTRYPOINT ["sewers"]
CMD ["--help"]

# The default image.
FROM runtime
