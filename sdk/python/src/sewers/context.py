"""What sewers says about the attempt a task is running as.

.. code-block:: python

    from sewers import context

    c = context()
    day = c.partition.key if c.partition else c.logical_time.date()
    scratch = c.scratch_dir  # also $TMPDIR; removed when the attempt ends
    target = c.output("lake/orders").location  # where to write it, this run

Every runner gives a task the file ``$SEWERS_CONTEXT`` names: the same
facts as the ``SEWERS_*`` variables, typed.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Partition:
    """The run's partition: its key, and for time partitions its window
    ``[start, end)``."""

    key: str
    start: datetime | None = None
    end: datetime | None = None


@dataclass(frozen=True)
class AssetLocation:
    """An asset, a partition of it, and where that partition lives, if its
    producer said."""

    key: str
    partition: str | None = None
    location: str | None = None


@dataclass(frozen=True)
class Context:
    """One attempt of one task."""

    run_id: str
    task_id: str
    #: Increases with every attempt of the task, whichever scheduler starts it.
    try_number: int
    #: Names this attempt (``sewers-`` and 16 hex digits).
    attempt_id: str
    #: The point in time the run is for; the same for every attempt of it.
    logical_time: datetime
    #: Where the attempt's own directory is (also ``$TMPDIR``).
    scratch_dir: str
    partition: Partition | None = None
    params: dict[str, str] = field(default_factory=dict)
    #: What the run consumed (asset-triggered runs), with where each is.
    inputs: list[AssetLocation] = field(default_factory=list)
    #: What the task writes, with where each goes for this run.
    outputs: list[AssetLocation] = field(default_factory=list)

    def output(self, key: str) -> AssetLocation:
        """The output `key`; a KeyError if the task doesn't write it."""
        for o in self.outputs:
            if o.key == key:
                return o
        raise KeyError(f"the task doesn't write {key}")


def context(path: str | os.PathLike[str] | None = None) -> Context:
    """Reads the attempt's context: from ``path``, or the file
    ``$SEWERS_CONTEXT`` names (set when sewers runs the task)."""
    if path is None:
        named = os.environ.get("SEWERS_CONTEXT")
        if not named:
            raise RuntimeError(
                "SEWERS_CONTEXT is not set: context() is for tasks sewers runs"
            )
        path = named
    raw: dict[str, Any] = json.loads(Path(path).read_text())
    partition = raw.get("partition")
    return Context(
        run_id=raw["run_id"],
        task_id=raw["task_id"],
        try_number=int(raw["try_number"]),
        attempt_id=raw["attempt_id"],
        logical_time=_time(raw["logical_time"]),
        scratch_dir=raw["scratch_dir"],
        partition=None
        if partition is None
        else Partition(
            key=partition["key"],
            start=_time(partition["start"]) if "start" in partition else None,
            end=_time(partition["end"]) if "end" in partition else None,
        ),
        params=dict(raw.get("params") or {}),
        inputs=[_asset(a) for a in raw.get("inputs") or []],
        outputs=[_asset(a) for a in raw.get("outputs") or []],
    )


def _asset(raw: dict[str, Any]) -> AssetLocation:
    return AssetLocation(
        key=raw["key"], partition=raw.get("partition"), location=raw.get("location")
    )


def _time(text: str) -> datetime:
    """RFC 3339, as sewers writes it: UTC, with up to nine fractional
    digits (a datetime holds six)."""
    text = re.sub(r"(\.\d{6})\d+", r"\1", text)
    return datetime.fromisoformat(text.replace("Z", "+00:00"))
