#!/usr/bin/env bash
# Fails if a crate depends (non-dev) on something its layer must not see.
# See docs/design/crate-split.md.
set -euo pipefail

forbid() {
    local crate=$1 pattern=$2
    local hits
    hits=$(cargo tree -p "$crate" -e normal --prefix none --quiet | grep -E "^($pattern) " | sort -u || true)
    if [[ -n $hits ]]; then
        echo "error: $crate must not depend on:" >&2
        echo "$hits" >&2
        return 1
    fi
    echo "ok: $crate"
}

status=0
forbid sewers-core 'tokio|redb|wasmtime|libc|clap|axum|utoipa' || status=1
forbid sewers-scheduler 'redb|wasmtime|libc|clap|object_store' || status=1
for runner in sewers-runner-process sewers-runner-wasm sewers-runner-plugin sewers-store-redb sewers-store-postgres sewers-logs; do
    forbid "$runner" 'sewers-scheduler|clap' || status=1
done
# A plugin is its own program: it speaks the protocol, and needs no runtime
# from sewers.
for plugin in sewers-runner-k8s sewers-runner-docker; do
    forbid "$plugin" 'sewers-scheduler|sewers-api|tokio|clap' || status=1
done
# The Vault client is blocking, for plugins without a runtime.
forbid sewers-vault 'tokio|sewers-core|sewers-scheduler' || status=1
# Signing is pure: keys in, tokens out.
forbid sewers-identity 'tokio|sewers-scheduler|sewers-api|redb|sqlx|clap' || status=1
# Notifications only need the store and an HTTP client.
forbid sewers-notify 'sewers-scheduler|sewers-api|sewers-store-redb|sewers-store-postgres|redb|sqlx|wasmtime|clap' || status=1
# The API only talks to the store through the MetadataStore trait.
forbid sewers-api 'sewers-scheduler|sewers-store-redb|sewers-store-postgres|sewers-runner-process|sewers-runner-wasm|sewers-logs|redb|sqlx|wasmtime|object_store|clap' || status=1
exit $status
