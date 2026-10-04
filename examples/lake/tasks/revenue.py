#!/usr/bin/env python3
"""Sums the orders of the day this run was created for.

Where they are is in $SEWERS_CONTEXT: the inputs the run consumed, each
with its location for that day, and where this task's own output goes.
"""
import json
import os
import pathlib

ctx = json.load(open(os.environ["SEWERS_CONTEXT"]))
day = ctx["partition"]["key"]
orders = next(i for i in ctx["inputs"] if i["key"] == "demo/orders")
out = next(o for o in ctx["outputs"] if o["key"] == "demo/revenue")

lines = (pathlib.Path(orders["location"]) / "orders.csv").read_text().splitlines()[1:]
total = sum(float(line.split(",")[1]) for line in lines)
target = pathlib.Path(out["location"])
target.mkdir(parents=True, exist_ok=True)
(target / "revenue.txt").write_text(f"{total:.2f}\n")
print(f"revenue for {day}: {total:.2f} from {len(lines)} orders in {orders['location']}")
