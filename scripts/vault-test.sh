#!/usr/bin/env bash
# Runs the tests that need a real Vault: starts a dev server in Docker
# (root token `root`), runs them against it, stops it.
set -euo pipefail
cd "$(dirname "$0")/.."
image=${VAULT_IMAGE:-hashicorp/vault:1.20}
port=${VAULT_PORT:-8201}
name=sewers-vault-test
docker rm -f "$name" >/dev/null 2>&1 || true
docker run -d --name "$name" --network host -e SKIP_SETCAP=true \
    -e VAULT_DEV_ROOT_TOKEN_ID=root -e VAULT_DEV_LISTEN_ADDRESS="127.0.0.1:$port" \
    "$image" server -dev >/dev/null
trap 'docker rm -f "$name" >/dev/null' EXIT
url="http://127.0.0.1:$port"
for _ in $(seq 1 60); do
    curl -fsS "$url/v1/sys/health" >/dev/null 2>&1 && break
    sleep 1
done
curl -fsS "$url/v1/sys/health" >/dev/null
export SEWERS_TEST_VAULT="$url"
cargo test -p sewers-identity --test vault -- --nocapture
