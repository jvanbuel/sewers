#!/usr/bin/env python3
"""A scripted stand-in for kubectl, enough for sewers-runner-k8s.

State lives in $FAKE_KUBE_DIR: jobs/<name>.json (the manifest plus when
it was created), a log of every call, and counters. What a job's pod does
is decided by its image, `fake/<behaviour>`:

  ok        runs after 0.1 s, exits 0 at 0.3 s, logging a line
  slow-ok   runs after 0.1 s, logs `tick N` every 0.1 s, exits 0 at 1.5 s
  exit-N    exits with code N at 0.3 s
  oom       is OOMKilled at 0.3 s
  invalid   waits with InvalidImageName
  pull      waits with ImagePullBackOff forever
  hang      runs until deleted
  chatty    writes 300 lines at once, exits 0 at 0.3 s

`get` calls fail in the context `down` (its API server doesn't answer);
`logs` honours `--limit-bytes`. Secrets (`apply`, `patch --type merge`,
`get secret`, `delete secret`) are kept in secrets/<name>.json.
"""
import datetime, fcntl, json, os, sys, time

state = os.environ["FAKE_KUBE_DIR"]
jobs = os.path.join(state, "jobs")
os.makedirs(jobs, exist_ok=True)
secrets = os.path.join(state, "secrets")
os.makedirs(secrets, exist_ok=True)
args = sys.argv[1:]
# Every call is bounded, so a hung API server can't wedge the plugin.
if not any(a.startswith("--request-timeout=") for a in args):
    sys.exit("fake kubectl: called without --request-timeout")
args = [a for a in args if not a.startswith("--request-timeout=")]
with open(os.path.join(state, "calls.log"), "a") as f:
    f.write(" ".join(args) + "\n")

# Global flags come first.
ns, ctx = "default", None
while args and args[0] in ("-n", "--namespace", "--context"):
    if args[0] == "--context":
        ctx = args[1]
    else:
        ns = args[1]
    args = args[2:]


def bump(counter):
    # Several kubectls run at once (one per attempt being created): read
    # and write the count under a lock, or one reads another's half-written
    # file.
    path = os.path.join(state, counter)
    with open(path, "a+") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.seek(0)
        n = int(f.read() or 0)
        f.seek(0)
        f.truncate()
        f.write(str(n + 1))


def load(name):
    path = os.path.join(jobs, name + ".json")
    if not os.path.exists(path):
        return None
    return json.load(open(path))


def behaviour(job):
    image = job["manifest"]["spec"]["template"]["spec"]["containers"][0]["image"]
    return image.split("/", 1)[1]


def pod_state(job):
    """(container state dict, job condition or None)."""
    age = time.time() - job["created"]
    b = behaviour(job)
    if b == "invalid":
        return {"waiting": {"reason": "InvalidImageName", "message": "bad name"}}, None
    if b == "pull":
        return {"waiting": {"reason": "ImagePullBackOff", "message": "back-off"}}, None
    if age < 0.1:
        return {"waiting": {"reason": "ContainerCreating"}}, None
    done = {"ok": 0.3, "slow-ok": 1.5, "oom": 0.3, "chatty": 0.3}.get(b, 0.3 if b.startswith("exit-") else None)
    if done is None or age < done:
        return {"running": {"startedAt": "2026-09-26T12:00:00Z"}}, None
    if b == "oom":
        return {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}, "Failed"
    code = int(b.split("-", 1)[1]) if b.startswith("exit-") else 0
    reason = "Completed" if code == 0 else "Error"
    return {"terminated": {"exitCode": code, "reason": reason}}, ("Complete" if code == 0 else "Failed")


def stamp(t):
    """RFC 3339 with nanoseconds, trailing zeros trimmed, as Go prints it."""
    d = datetime.datetime.fromtimestamp(t, datetime.timezone.utc)
    frac = ("%09d" % (d.microsecond * 1000)).rstrip("0")
    return d.strftime("%Y-%m-%dT%H:%M:%S") + ("." + frac if frac else "") + "Z"


def log_lines(job):
    """(time, text) of every line the pod has written so far."""
    b = behaviour(job)
    created, now = job["created"], time.time()
    if b == "slow-ok":
        lines = [(created + 0.1 * i, "tick %d" % i) for i in range(1, 15)]
    elif b == "chatty":
        lines = [(created + 0.1 + 0.0001 * i, "line %04d %s" % (i, "x" * 40)) for i in range(300)]
    elif b in ("invalid", "pull"):
        lines = []
    else:
        lines = [(created + 0.1, "hello from the pod")]
    return [(t, text) for t, text in lines if t <= now]


def selected(selector):
    """Jobs matching `sewers.dev/attempt in (a,b)`, or `job-name=x`."""
    if selector.startswith("job-name="):
        names = [selector.split("=", 1)[1]]
    else:
        inside = selector[selector.index("(") + 1:selector.index(")")]
        names = [n.strip() for n in inside.split(",")]
    return [(n, load(n)) for n in names if load(n) is not None]


def not_found(name):
    sys.stderr.write('Error from server (NotFound): jobs.batch "%s" not found\n' % name)
    sys.exit(1)


def merge(into, patch):
    for k, v in patch.items():
        if isinstance(v, dict) and isinstance(into.get(k), dict):
            merge(into[k], v)
        else:
            into[k] = v


cmd = args[0]
if cmd == "get" and ctx == "down":
    sys.stderr.write("Unable to connect to the server: dial tcp: i/o timeout\n")
    sys.exit(1)
if cmd == "create":
    manifest = json.load(sys.stdin)
    name = manifest["metadata"]["name"]
    if load(name) is not None:
        sys.stderr.write('Error from server (AlreadyExists): jobs.batch "%s" already exists\n' % name)
        sys.exit(1)
    json.dump({"manifest": manifest, "created": time.time(), "namespace": ns, "context": ctx},
              open(os.path.join(jobs, name + ".json"), "w"))
    bump("created")
    if "json" in args:
        manifest["metadata"]["uid"] = "uid-" + name
        print(json.dumps(manifest))
    else:
        print("job.batch/" + name)
elif cmd == "apply":
    manifest = json.load(sys.stdin)
    assert manifest["kind"] == "Secret", manifest["kind"]
    name = manifest["metadata"]["name"]
    path = os.path.join(secrets, name + ".json")
    if os.path.exists(path):
        old = json.load(open(path))
        merge(old, manifest)
        manifest = old
    json.dump(manifest, open(path, "w"))
    bump("applied")
    print("secret/" + name + " configured")
elif cmd == "patch" and args[1] == "secret":
    name = args[2]
    path = os.path.join(secrets, name + ".json")
    if not os.path.exists(path):
        sys.stderr.write('Error from server (NotFound): secrets "%s" not found\n' % name)
        sys.exit(1)
    secret = json.load(open(path))
    merge(secret, json.loads(args[args.index("-p") + 1]))
    json.dump(secret, open(path, "w"))
    bump("patched")
    print("secret/" + name + " patched")
elif cmd == "delete" and args[1] == "secret":
    path = os.path.join(secrets, args[2] + ".json")
    if os.path.exists(path):
        os.remove(path)
elif cmd == "get" and args[1] == "jobs":
    bump("list-jobs")
    items = []
    for name, job in selected(args[args.index("-l") + 1]):
        _, cond = pod_state(job)
        status = {}
        if cond == "Complete":
            status = {"succeeded": 1, "conditions": [{"type": "Complete", "status": "True"}]}
        elif cond == "Failed":
            status = {"failed": 1, "conditions": [{"type": "Failed", "status": "True",
                                                  "reason": "BackoffLimitExceeded"}]}
        items.append({"metadata": {"name": name, "labels": {"sewers.dev/attempt": name}},
                      "status": status})
    print(json.dumps({"items": items}))
elif cmd == "get" and args[1] == "pods":
    items = []
    for name, job in selected(args[args.index("-l") + 1]):
        if time.time() - job["created"] < 0.05:
            continue
        container, _ = pod_state(job)
        items.append({
            "metadata": {"name": name + "-abcde", "creationTimestamp": stamp(job["created"]),
                         "labels": {"job-name": name, "sewers.dev/attempt": name}},
            "status": {"containerStatuses": [{"name": "task", "state": container}]},
        })
    print(json.dumps({"items": items}))
elif cmd == "logs":
    pod = [a for a in args if a.startswith("pod/")][0][4:]
    name = pod.rsplit("-", 1)[0]
    job = load(name)
    if job is None:
        sys.stderr.write('Error from server (NotFound): pods "%s" not found\n' % pod)
        sys.exit(1)
    since = [a.split("=", 1)[1] for a in args if a.startswith("--since-time=")]
    limit = [int(a.split("=", 1)[1]) for a in args if a.startswith("--limit-bytes=")]
    out = ""
    for t, text in log_lines(job):
        # Like the API: whole seconds, so a line from that second comes again.
        if since and stamp(int(t)) < since[0]:
            continue
        out += (stamp(t) + " " + text if "--timestamps" in args else text) + "\n"
    # Like the API: cut at the limit, mid-line if need be.
    sys.stdout.write(out[: limit[0]] if limit else out)
elif cmd == "delete":
    name = args[2]
    path = os.path.join(jobs, name + ".json")
    if os.path.exists(path):
        os.remove(path)
        bump("deleted")
else:
    sys.stderr.write("fake kubectl: unexpected call %r\n" % args)
    sys.exit(2)
