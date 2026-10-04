#!/usr/bin/env bash
# Checks what the images carry: the plugins (found without flags), kubectl
# and the docker CLI, a Docker task run through the host's daemon, and, in
# the `full` image, DAG programs written with the SDKs. Usage:
#
#   scripts/image-test.sh
#
# Set IMAGE_TEST_NO_BUILD=1 to use already built `sewers:local` and
# `sewers:local-full` images (SEWERS_IMAGE, SEWERS_FULL_IMAGE to name others).
set -euo pipefail

image=${SEWERS_IMAGE:-sewers:local}
full=${SEWERS_FULL_IMAGE:-sewers:local-full}
if [[ ${IMAGE_TEST_NO_BUILD:-} != 1 ]]; then
    docker build -t "$image" .
    docker build --target full -t "$full" .
fi

work=$(mktemp -d)
# The containers write as their own user: what they wrote is removed from
# inside one.
cleanup() {
    docker run --rm -v "$work:/work" --entrypoint sh "$image" -c 'rm -rf /work/* /work/.[!.]*' >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT
chmod 777 "$work"
fail() { echo "error: $*" >&2; exit 1; }

echo "the plugins are found"
types=$(docker run --rm "$image" schema | jq -r '."$defs".Run.oneOf[].properties.type.const' | sort | xargs)
[[ $types == "docker empty k8s process wasm" ]] || fail "task types: $types"

echo "kubectl and the docker CLI are there"
docker run --rm --entrypoint kubectl "$image" version --client >/dev/null
docker run --rm --entrypoint docker "$image" --version >/dev/null

echo "a Docker task runs, through the host's daemon"
docker image inspect busybox:1.36 >/dev/null 2>&1 || docker pull -q busybox:1.36 >/dev/null
cat >"$work/hello.yaml" <<'YAML'
name: hello_docker
tasks:
  - id: greet
    run: { type: docker, image: "busybox:1.36", pull: never, command: [echo, hello from a container] }
YAML
docker run --rm \
    -v /var/run/docker.sock:/var/run/docker.sock \
    --group-add "$(stat -c %g /var/run/docker.sock)" \
    -v "$work:/work" -w /work \
    -e SEWERS_DB=/work/meta.redb -e SEWERS_LOGS=/work/logs \
    "$image" run /work/hello.yaml
grep -rq "hello from a container" "$work/logs" || fail "the task's output isn't in its log"

echo "the full image runs DAG programs written with the SDKs"
mkdir -p "$work/dags"
cat >"$work/dags/from_python.py" <<'PY'
from sewers import dag, process

d = dag("from_python")
d.task("t", process(["true"]))
PY
cat >"$work/dags/from_typescript.ts" <<'TS'
import { dag, process } from "@sewers/sdk";

const d = dag("from_typescript");
d.task("t", process({ command: ["true"] }));
export default d;
TS
for dag in from_python.py from_typescript.ts; do
    out=$(docker run --rm -v "$work/dags:/dags:ro" "$full" validate "/dags/$dag")
    grep -q "DAG \`${dag%.*}\` is valid" <<<"$out" || fail "$dag: $out"
done
if docker run --rm --entrypoint sh "$image" -c 'command -v python3 || command -v node' >/dev/null; then
    fail "the default image has an interpreter; it should be small"
fi
echo "ok: $image, $full"
