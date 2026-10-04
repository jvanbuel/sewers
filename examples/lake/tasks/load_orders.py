#!/usr/bin/env python3
"""Writes a day of made-up orders where demo/orders lives for this run's day.

Only the standard library, so it runs anywhere; with the SDK it is
`from sewers import context; context().output("demo/orders").location`.
"""
import json
import os
import pathlib
import random

ctx = json.load(open(os.environ["SEWERS_CONTEXT"]))
day = ctx["partition"]["key"]
out = next(o for o in ctx["outputs"] if o["key"] == "demo/orders")
target = pathlib.Path(out["location"])

# The same orders for the same day, written over what a failed attempt left:
# running a day again is harmless.
rng = random.Random(day)
rows = [(f"{day}-{i:03}", round(rng.uniform(5, 500), 2)) for i in range(rng.randint(20, 60))]
target.mkdir(parents=True, exist_ok=True)
(target / "orders.csv").write_text(
    "id,amount\n" + "".join(f"{id},{amount}\n" for id, amount in rows)
)
print(f"wrote {len(rows)} orders for {day} to {target}")

# With an `identity` in the environment file, the attempt has tokens of its
# own: the cloud SDKs find theirs by themselves.
if "SEWERS_IDENTITY_TOKEN_FILE" in os.environ:
    print("this attempt's token is in", os.environ["SEWERS_IDENTITY_TOKEN_FILE"])
