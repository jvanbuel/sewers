"""Write sewers DAGs in Python.

.. code-block:: python

    from datetime import timedelta
    from sewers import dag, daily, defaults, k8s, process

    etl = dag(
        "etl",
        schedule="partitions",
        partitions=daily("2026-01-01"),
        defaults=defaults(retries=2, timeout=timedelta(minutes=30)),
    )
    extract = etl.task("extract", process(["python", "extract.py"]))
    load = etl.task("load", k8s("ghcr.io/acme/etl:1.4"), outputs=["lake/orders"])
    extract >> load

``sewers validate etl.py`` (and ``push``, ``serve``) runs the file and
takes the DAG it defines at module level; there is nothing to call. The
types, and a function per runner (``process``, ``k8s``, ...), are
generated from the DAG schema (``sewers.types``); this module only adds
the builder.
"""

from __future__ import annotations

import copy
import json
import sys
from collections.abc import Iterable
from datetime import timedelta
from typing import IO, Unpack, cast, overload

from .context import AssetLocation, Context, Partition, context
from .types import (
    AssetSchedule,
    CronPartitions,
    Dag,
    DagOptions,
    DailyPartitions,
    HourlyPartitions,
    Mapping,
    Run,
    SecretRef,
    StaticPartitions,
    Task,
    TaskDefaults,
    TaskOptions,
    docker,
    empty,
    k8s,
    process,
    wasm,
)

__all__ = [
    "AssetLocation",
    "Context",
    "DagBuilder",
    "Partition",
    "TaskRef",
    "context",
    "cron_windows",
    "dag",
    "daily",
    "defaults",
    "docker",
    "empty",
    "hourly",
    "k8s",
    "on_assets",
    "k8s_secret",
    "process",
    "static_keys",
    "vault_secret",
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
        task_id: str,
        run: Run,
        /,
        *,
        after: Iterable[TaskRef | str] = (),
        **options: Unpack[TaskOptions],
    ) -> TaskRef:
        """Adds a task that runs ``run`` (``process(...)``, ``k8s(...)``, ...)
        after the tasks in ``after`` (and ``depends_on``)."""
        if any(t["id"] == task_id for t in self._tasks):
            raise ValueError(f"DAG `{self.name}` has a task `{task_id}` twice")
        task = cast(Task, {"id": task_id, "run": run, **options})
        self._tasks.append(task)
        ref = TaskRef(self, task)
        ref.after(*after)
        return ref

    def to_dict(self) -> Dag:
        """The DAG, as sewers reads it (a copy, durations in seconds)."""
        d = {"name": self.name, **self._options, "tasks": self._tasks}
        return cast(Dag, _plain(copy.deepcopy(d)))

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


def defaults(**settings: Unpack[TaskDefaults]) -> TaskDefaults:
    """What every task of a DAG gets unless it says otherwise."""
    return settings


def _plain(value: object) -> object:
    """``value`` with timedeltas as whole seconds."""
    if isinstance(value, timedelta):
        seconds = value.total_seconds()
        if seconds != int(seconds) or seconds < 0:
            raise ValueError(f"durations are whole seconds, not {value}")
        return int(seconds)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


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


def vault_secret(path: str, field: str) -> SecretRef:
    """A secret in Vault: ``field`` of the secret at ``path`` (as ``vault
    read`` takes it), read where the task runs with its own Vault login."""
    return {"vault": f"{path}#{field}"}


def k8s_secret(secret: str, key: str) -> SecretRef:
    """A key of a Kubernetes Secret in the pod's namespace, read by the
    kubelet."""
    return {"k8s": f"{secret}/{key}"}


def on_assets(*assets: str, mapping: Mapping | None = None) -> AssetSchedule:
    """A schedule: a run when all of ``assets`` have new materializations."""
    schedule: AssetSchedule = {"assets": list(assets)}
    if mapping is not None:
        schedule["mapping"] = mapping
    return schedule
