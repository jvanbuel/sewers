#!/usr/bin/env python3
"""A protocol-2 plugin for the host's tests: attempts "run" in a pretend
cluster kept in $FAKE_STATE, one file per attempt. What an attempt does
depends on its config's `mode`:

  ok      logs 3 lines (0.1 s apart) and succeeds at 0.4 s
  slow    logs 10 lines (0.1 s apart) and succeeds at 1.2 s
  long    succeeds at 2.5 s
  fail    fails (external) at 0.3 s
  hang    runs until cancelled
  reject  can't be submitted (a user error)

Every call is recorded in calls.jsonl; log cursors are line counts. With
$FAKE_IDENTITY set, it delivers identities: each attempt's files, as
submitted and refreshed, are appended to <attempt>.identity.jsonl.
"""
import json, os, sys, time

state = os.environ["FAKE_STATE"]
os.makedirs(state, exist_ok=True)
call = sys.argv[1]
req = json.load(sys.stdin) if call not in ("describe",) else None


def record(ids):
    with open(os.path.join(state, "calls.jsonl"), "a") as f:
        f.write(json.dumps({"call": call, "attempts": ids}) + "\n")


def path(attempt_id):
    return os.path.join(state, attempt_id + ".json")


def load(attempt_id):
    try:
        return json.load(open(path(attempt_id)))
    except FileNotFoundError:
        return None


def lines(job, now):
    age = now - job["created"]
    n = {"ok": 3, "slow": 10}.get(job["mode"], 0)
    return ["line %d" % (i + 1) for i in range(n) if age >= 0.1 * (i + 1)]


def status(job, now):
    age = now - job["created"]
    mode = job["mode"]
    if age < 0.05:
        return {"state": "pending"}
    done = {"ok": 0.4, "slow": 1.2, "long": 2.5, "fail": 0.3}.get(mode)
    if done is None or age < done:
        return {"state": "running"}
    if mode == "fail":
        return {"state": "failed", "kind": "external", "reason": "the warehouse said 503"}
    return {"state": "succeeded"}


def keep_identity(attempt):
    identity = attempt["context"].get("identity")
    if identity is not None:
        with open(path(attempt["context"]["attempt_id"]) + ".identity.jsonl", "a") as f:
            f.write(json.dumps(identity) + "\n")


if call == "describe":
    describe = {"protocol": 2, "poll_ms": 50}
    if os.environ.get("FAKE_IDENTITY"):
        describe["identity"] = True
    print(json.dumps(describe))
elif call == "prepare":
    print(json.dumps({"config": req["config"]}))
elif call == "submit":
    a = req["context"]["attempt_id"]
    record([a])
    mode = req["config"]["mode"]
    if mode == "reject":
        print(json.dumps({"outcome": "failed", "kind": "user", "reason": "no such image"}))
    elif load(a) is not None:
        print(json.dumps({"outcome": "submitted", "existed": True}))
    else:
        json.dump({"mode": mode, "created": time.time()}, open(path(a), "w"))
        keep_identity(req)
        with open(os.path.join(state, "created"), "a") as f:
            f.write(a + "\n")
        print(json.dumps({"outcome": "submitted"}))
elif call == "status":
    ids = [x["context"]["attempt_id"] for x in req["attempts"]]
    record(ids)
    now = time.time()
    out = {}
    for a in ids:
        job = load(a)
        if job is not None:
            out[a] = status(job, now)
    print(json.dumps({"statuses": out}))
elif call == "logs":
    ids = [x["attempt"]["context"]["attempt_id"] for x in req["attempts"]]
    record(ids)
    now = time.time()
    out = {}
    for x in req["attempts"]:
        a = x["attempt"]["context"]["attempt_id"]
        job = load(a)
        if job is None:
            continue
        seen = int(x.get("cursor") or 0)
        new = lines(job, now)[seen:]
        out[a] = {"text": "".join(l + "\n" for l in new), "cursor": str(seen + len(new))}
    print(json.dumps({"logs": out}))
elif call == "refresh":
    record([x["context"]["attempt_id"] for x in req["attempts"]])
    for x in req["attempts"]:
        keep_identity(x)
elif call == "cancel":
    a = req["context"]["attempt_id"]
    record([a])
    if os.path.exists(path(a)):
        os.remove(path(a))
else:
    sys.stderr.write("unknown call %s\n" % call)
    sys.exit(2)
