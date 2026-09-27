#!/usr/bin/env bash
# Builds the Lean models and their proofs (verify/), fails if any proof is
# missing (`sorry`) or any axiom beyond Lean's own is used, then runs the
# differential tests that hold the Rust code to the models.
# Needs Lean 4 (elan; the version is in verify/lean-toolchain).
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.elan/bin:$PATH"

out=$(cd verify && lake build 2>&1) || { echo "$out"; echo "error: the Lean build failed" >&2; exit 1; }
if grep -q "declaration uses 'sorry'" <<<"$out"; then
    grep "declaration uses 'sorry'" <<<"$out" >&2
    echo "error: unproven theorems (sorry) in verify/" >&2
    exit 1
fi
if grep -rn --include='*.lean' -E '^\s*(axiom|unsafe|@\[implemented_by|@\[extern)' verify/SewersModel verify/SewersModel.lean >&2; then
    echo "error: axioms or unchecked implementations in the models" >&2
    exit 1
fi
echo "ok: proofs"

SEWERS_LEAN_MODEL="$PWD/verify/.lake/build/bin/sewers-model" \
    cargo test -q -p sewers-core --test model
