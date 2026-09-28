"""Write sewers DAGs in Python.

.. code-block:: python

    from sewers import dag, daily, k8s, process

    etl = dag("etl", schedule="partitions", partitions=daily("2026-01-01"))
    extract = etl.task("extract", process(command=["python", "extract.py"]))
    load = etl.task("load", k8s(image="ghcr.io/acme/etl:1.4"), outputs=["lake/orders"])
    extract >> load

    if __name__ == "__main__":
        etl.emit()

``sewers validate etl.py`` (and ``run``, ``serve``) runs the file and
reads the DAG it prints. The types, and a function per runner (``process``,
``k8s``, ...), are generated from the DAG schema (``sewers.types``); this
module only adds the builder.
"""

from __future__ import annotations

import copy
import json
import sys
from collections.abc import Iterable
from typing import IO, Unpack, cast, overload

from .types import (
    AssetSchedule,
    CronPartitions,
    Dag,
    DagOptions,
    DailyPartitions,
    HourlyPartitions,
    Mapping,
    Run,
    StaticPartitions,
    Task,
    TaskOptions,
    docker,
    empty,
    k8s,
    process,
    wasm,
)

__all__ = [
    "DagBuilder",
    "TaskRef",
    "cron_windows",
    "dag",
    "daily",
    "docker",
    "empty",
    "hourly",
    "k8s",
    "on_assets",
    "process",
    "static_keys",
    "wasm",
]

def dag(name: str, **options: Unpack[DagOptions]) -> DagBuilder:
    """Starts a DAG named ``name``; add tasks with :meth:`DagBuilder.task`."""
    return DagBuilder(name, **options)


class DagBuilder:
    """A DAG being written."""

    #: How sewers finds the DAG a file defines (see ``sewers_core::source``).
    __sewers_dag__ = True

    def __init__(self, name: str, **options: Unpack[DagOptions]) -> None:
        self.name = name
        self._options = options
        self._tasks: list[Task] = []

    def task(
        self,
        id: str,
        run: Run,
        *,
        after: Iterable[TaskRef | str] = (),
        **options: Unpack[TaskOptions],
    ) -> TaskRef:
        """Adds a task that runs ``run`` (``process(...)``, ``k8s(...)``, ...)
        after the tasks in ``after`` (and ``depends_on``)."""
        if any(t["id"] == id for t in self._tasks):
            raise ValueError(f"DAG `{self.name}` has a task `{id}` twice")
        task = cast(Task, {"id": id, "run": run, **options})
        self._tasks.append(task)
        ref = TaskRef(self, task)
        ref.after(*after)
        return ref

    def to_dict(self) -> Dag:
        """The DAG, as sewers reads it (a copy)."""
        d = cast(Dag, {"name": self.name, **self._options, "tasks": self._tasks})
        return copy.deepcopy(d)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    def emit(self, out: IO[str] | None = None) -> None:
        """Prints the DAG as JSON (to stdout), for sewers to read."""
        (out or sys.stdout).write(self.to_json() + "\n")


class TaskRef:
    """A task of a :class:`DagBuilder`; ``a >> b`` makes ``b`` wait for ``a``."""

    def __init__(self, dag: DagBuilder, task: Task) -> None:
        self.dag = dag
        self._task = task

    @property
    def id(self) -> str:
        return self._task["id"]

    def after(self, *upstream: TaskRef | str) -> TaskRef:
        """Makes this task wait for ``upstream`` (tasks or their ids)."""
        deps = self._task.setdefault("depends_on", [])
        for u in upstream:
            if isinstance(u, TaskRef):
                if u.dag is not self.dag:
                    raise ValueError(f"`{u.id}` is a task of another DAG")
                u = u.id
            if u not in deps:
                deps.append(u)
        if not deps:
            del self._task["depends_on"]
        return self

    @overload
    def __rshift__(self, other: TaskRef) -> TaskRef: ...
    @overload
    def __rshift__(self, other: list[TaskRef]) -> list[TaskRef]: ...
    def __rshift__(self, other: TaskRef | list[TaskRef]) -> TaskRef | list[TaskRef]:
        for o in other if isinstance(other, list) else [other]:
            o.after(self)
        return other

    def __rrshift__(self, other: list[TaskRef]) -> TaskRef:
        """``[a, b] >> c``."""
        return self.after(*other)

    def __repr__(self) -> str:
        return f"TaskRef({self.dag.name}.{self.id})"


def daily(start: str) -> DailyPartitions:
    """One partition per UTC day from ``start`` (a date)."""
    return {"daily": {"start": start}}


def hourly(start: str) -> HourlyPartitions:
    """One partition per hour from ``start`` (on the hour)."""
    return {"hourly": {"start": start}}


def cron_windows(schedule: str, start: str) -> CronPartitions:
    """Partitions between consecutive times of a cron ``schedule``."""
    return {"cron": {"schedule": schedule, "start": start}}


def static_keys(*keys: str) -> StaticPartitions:
    """A fixed list of partitions."""
    return {"static": list(keys)}


def on_assets(*assets: str, mapping: Mapping | None = None) -> AssetSchedule:
    """A schedule: a run when all of ``assets`` have new materializations."""
    schedule: AssetSchedule = {"assets": list(assets)}
    if mapping is not None:
        schedule["mapping"] = mapping
    return schedule
