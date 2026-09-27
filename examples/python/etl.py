"""examples/etl/etl.yaml, in Python.

    pip install ../../sdk/python     # once
    sewers validate etl.py
"""

from sewers import dag, process, wasm

etl = dag(
    "etl_py",
    description="Extract two sources in parallel, transform in Wasm, then load.",
    max_active_tasks=4,
    defaults={"retries": 1, "retry_delay_secs": 1, "timeout_secs": 60},
)

orders = etl.task(
    "extract_orders",
    process(command=["sh", "-c", "echo extracting orders for run $SEWERS_RUN_ID; sleep 1"]),
)
customers = etl.task(
    "extract_customers",
    process(command=["sh", "-c", "echo extracting customers; sleep 1"]),
)
transform = etl.task(
    "transform",
    # Paths are relative to this file, as in YAML.
    wasm(module="../etl/greet.wat", fuel=10_000_000, max_memory_mb=64, env={"STAGE": "transform"}),
)
load = etl.task(
    "load",
    process(command=["sh", "-c", "echo loading; sleep 2; echo done"]),
    timeout_secs=30,
)

[orders, customers] >> transform >> load

if __name__ == "__main__":
    etl.emit()
