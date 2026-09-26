#!/usr/bin/env python3
"""A scripted stand-in for kubectl, enough for sewers-runner-k8s.

State lives in $FAKE_KUBE_DIR: jobs/<name>.json (the manifest plus when
it was created), a log of every call, and counters. What a job's pod does
is decided by its image, `fake/<behaviour>`:

  ok        runs after 0.1 s, exits 0 at 0.3 s, logging a line
  slow-ok   runs after 0.1 s, exits 0 at 1.5 s
  exit-N    exits with code N at 0.3 s
  oom       is OOMKilled at 0.3 s
  invalid   waits with InvalidImageName
  pull      waits with ImagePullBackOff forever
  hang      runs until deleted
"""
import json, os, sys, time

state = os.environ["FAKE_KUBE_DIR"]
jobs = os.path.join(state, "jobs")
os.makedirs(jobs, exist_ok=True)
args = sys.argv[1:]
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
    path = os.path.join(state, counter)
    n = int(open(path).read()) if os.path.exists(path) else 0
    open(path, "w").write(str(n + 1))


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
    done = {"ok": 0.3, "slow-ok": 1.5, "oom": 0.3}.get(b, 0.3 if b.startswith("exit-") else None)
    if done is None or age < done:
        return {"running": {"startedAt": "2026-09-26T12:00:00Z"}}, None
    if b == "oom":
        return {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}, "Failed"
    code = int(b.split("-", 1)[1]) if b.startswith("exit-") else 0
    reason = "Completed" if code == 0 else "Error"
    return {"terminated": {"exitCode": code, "reason": reason}}, ("Complete" if code == 0 else "Failed")


def not_found(name):
    sys.stderr.write('Error from server (NotFound): jobs.batch "%s" not found\n' % name)
    sys.exit(1)


cmd = args[0]
if cmd == "create":
    manifest = json.load(sys.stdin)
    name = manifest["metadata"]["name"]
    if load(name) is not None:
        sys.stderr.write('Error from server (AlreadyExists): jobs.batch "%s" already exists\n' % name)
        sys.exit(1)
    json.dump({"manifest": manifest, "created": time.time(), "namespace": ns, "context": ctx},
              open(os.path.join(jobs, name + ".json"), "w"))
    bump("created")
    print("job.batch/" + name)
elif cmd == "get" and args[1] == "job":
    name = args[2]
    job = load(name)
    if job is None:
        not_found(name)
    _, cond = pod_state(job)
    status = {}
    if cond == "Complete":
        status = {"succeeded": 1, "conditions": [{"type": "Complete", "status": "True"}]}
    elif cond == "Failed":
        status = {"failed": 1, "conditions": [{"type": "Failed", "status": "True",
                                              "reason": "BackoffLimitExceeded"}]}
    print(json.dumps({"metadata": {"name": name}, "status": status}))
elif cmd == "get" and args[1] == "pods":
    name = args[args.index("-l") + 1].split("=", 1)[1]
    job = load(name)
    items = []
    if job is not None and time.time() - job["created"] >= 0.05:
        container, _ = pod_state(job)
        items.append({
            "metadata": {"name": name + "-abcde", "creationTimestamp": "2026-09-26T12:00:00Z"},
            "status": {"containerStatuses": [{"name": "task", "state": container}]},
        })
    print(json.dumps({"items": items}))
elif cmd == "logs":
    pod = [a for a in args if a.startswith("pod/")][0][4:]
    name = pod.rsplit("-", 1)[0]
    job = load(name)
    if job is None:
        sys.exit(1)
    print("hello from the pod", flush=True)
    while True:
        job = load(name)
        if job is None:
            break
        container, cond = pod_state(job)
        if cond is not None:
            break
        time.sleep(0.05)
elif cmd == "delete":
    name = args[2]
    path = os.path.join(jobs, name + ".json")
    if os.path.exists(path):
        os.remove(path)
        bump("deleted")
else:
    sys.stderr.write("fake kubectl: unexpected call %r\n" % args)
    sys.exit(2)
