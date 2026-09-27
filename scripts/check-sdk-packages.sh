#!/usr/bin/env bash
# Builds the SDKs' packages as they would be published, installs each into
# a clean place and uses it: the Python wheel in a fresh venv, the npm
# tarball in a fresh project. Leaves the packages in $1 (default: a
# temporary directory), for the release workflow to publish. Needs python3
# (with venv) and npm.
set -euo pipefail
export PIP_DISABLE_PIP_VERSION_CHECK=1
root=$(cd "$(dirname "$0")/.." && pwd)
out=${1:-$(mktemp -d)}
mkdir -p "$out"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail() { echo "error: $*" >&2; exit 1; }

echo "python: building"
python3 -m venv "$work/build-env"
"$work/build-env/bin/pip" install -q build twine
"$work/build-env/bin/python" -m build --outdir "$out/python" "$root/sdk/python" >/dev/null
"$work/build-env/bin/twine" check --strict "$out"/python/* >/dev/null
wheel=$(ls "$out"/python/*.whl)
for f in sewers/__init__.py sewers/types.py sewers/py.typed; do
    unzip -l "$wheel" | grep -q " $f\$" || fail "$f is not in $wheel"
done

echo "python: installing and using"
python3 -m venv "$work/use-env"
"$work/use-env/bin/pip" install -q "$wheel"
dag=$(cd "$work" && "$work/use-env/bin/python" -c '
from sewers import dag, process
d = dag("from_wheel")
d.task("t", process(command=["true"]))
d.emit()
')
grep -q '"name": "from_wheel"' <<<"$dag" || fail "unexpected output: $dag"

echo "npm: building"
(cd "$root/sdk/typescript" && npm ci --no-audit --no-fund -s && npm pack -s --pack-destination "$out") >/dev/null
tarball=$(ls "$out"/*.tgz)
for f in package/dist/index.js package/dist/index.d.ts package/dist/types.js; do
    tar -tzf "$tarball" | grep -qx "$f" || fail "$f is not in $tarball"
done

echo "npm: installing and using"
mkdir "$work/project"
cd "$work/project"
npm init -y -s >/dev/null
npm install -s --no-audit --no-fund "$tarball" >/dev/null
cat >dag.mjs <<'JS'
import { dag, process } from "@sewers/sdk";
const d = dag("from_tarball");
d.task("t", process({ command: ["true"] }));
d.emit();
JS
dag=$(node dag.mjs)
grep -q '"name":"from_tarball"' <<<"$dag" || fail "unexpected output: $dag"
echo "ok: $(basename "$wheel"), $(basename "$tarball") in $out"
