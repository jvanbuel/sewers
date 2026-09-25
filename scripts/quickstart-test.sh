#!/usr/bin/env bash
# Smoke-tests a docker compose setup end to end: the API comes up, lists the
# example DAG, a scheduled run succeeds, and its task log is readable
# through the API. Usage:
#
#   scripts/quickstart-test.sh [compose file]      (default: docker-compose.yml)
#
# Set QUICKSTART_NO_BUILD=1 to use an already built `sewers:local` image.
set -euo pipefail

file=${1:-docker-compose.yml}
project="sewers-smoke-$$"
port=${SEWERS_PORT:-18080}
token=smoke-test-token
export SEWERS_PORT=$port SEWERS_API_TOKEN=$token
api="http://127.0.0.1:$port/api/v1"
compose() { docker compose -p "$project" -f "$file" "$@"; }

cleanup() {
    status=$?
    if [[ $status -ne 0 ]]; then
        echo "--- logs ---" >&2
        compose logs --no-color --tail 50 >&2 || true
    fi
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    exit $status
}
trap cleanup EXIT

# Retries `$@` every second until it succeeds or `$1` seconds pass.
retry() {
    local secs=$1
    shift
    for _ in $(seq "$secs"); do
        if "$@" >/dev/null 2>&1; then return 0; fi
        sleep 1
    done
    echo "timed out after ${secs}s: $*" >&2
    return 1
}

get() { curl -fsS -H "Authorization: Bearer $token" "$api$1"; }

if [[ ${QUICKSTART_NO_BUILD:-} == 1 ]]; then
    compose up -d --no-build
else
    compose up -d --build
fi

echo "waiting for the API"
retry 120 curl -fsS "$api/health"

echo "checking the web UI is served"
curl -fsS "http://127.0.0.1:$port/" | grep -q '/_app/' || {
    echo "/ doesn't serve the built web UI" >&2
    exit 1
}

echo "checking the example DAG is registered"
retry 30 sh -c "curl -fsS -H 'Authorization: Bearer $token' '$api/dags' | jq -e '.dags[] | select(.name == \"hello\")'"
[[ $(curl -s -o /dev/null -w '%{http_code}' "$api/dags") == 401 ]] || {
    echo "the API answered without a token" >&2
    exit 1
}

echo "waiting for a successful run"
has_success() { get "/runs?dag=hello&state=success" | jq -e '.runs | length > 0'; }
retry 90 has_success
run=$(get "/runs?dag=hello&state=success" | jq -r '.runs[0].run_id')

echo "reading the task log of $run"
log=$(get "/runs/$run/tasks/greet/attempts/1/log")
grep -q "Hello from sewers" <<<"$log" || {
    echo "unexpected log: $log" >&2
    exit 1
}
echo "ok: $file"
