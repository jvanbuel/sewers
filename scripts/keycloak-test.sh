#!/usr/bin/env bash
# Signs in through a real Keycloak (in Docker): starts one with the test
# realm, runs crates/sewers-api/tests/keycloak.rs against it, stops it.
set -euo pipefail
cd "$(dirname "$0")/.."
image=${KEYCLOAK_IMAGE:-keycloak/keycloak:26.0}
port=${KEYCLOAK_PORT:-8089}
name=sewers-keycloak-test
docker rm -f "$name" >/dev/null 2>&1 || true
docker run -d --name "$name" --network host \
    -e KC_HTTP_PORT="$port" \
    -e KC_BOOTSTRAP_ADMIN_USERNAME=admin -e KC_BOOTSTRAP_ADMIN_PASSWORD=admin \
    -v "$PWD/crates/sewers-api/tests/fixtures/keycloak-realm.json:/opt/keycloak/data/import/sewers.json:ro" \
    "$image" start-dev --import-realm >/dev/null
trap 'docker rm -f "$name" >/dev/null' EXIT
url="http://127.0.0.1:$port"
for _ in $(seq 1 120); do
    if curl -fsS "$url/realms/sewers/.well-known/openid-configuration" >/dev/null 2>&1; then
        break
    fi
    sleep 2
done
curl -fsS "$url/realms/sewers/.well-known/openid-configuration" >/dev/null
SEWERS_TEST_KEYCLOAK="$url" cargo test -p sewers-api --features sso --test keycloak -- --nocapture
