"""The builder: what it writes, and the mistakes it refuses."""

from __future__ import annotations

import io
import json
import unittest

from sewers import (
    cron_windows,
    daily,
    dag,
    empty,
    hourly,
    k8s,
    on_assets,
    process,
    static_keys,
)


class DagTest(unittest.TestCase):
    def test_a_dag_is_its_tasks_and_options(self) -> None:
        etl = dag("etl", schedule="0 3 * * *", defaults={"retries": 2})
        etl.task("extract", process(command=["python", "extract.py"]))
        etl.task(
            "load",
            k8s(image="etl:1.4", namespace="data"),
            depends_on=["extract"],
            outputs=["lake/orders"],
            retries=5,
        )
        self.assertEqual(
            etl.to_dict(),
            {
                "name": "etl",
                "schedule": "0 3 * * *",
                "defaults": {"retries": 2},
                "tasks": [
                    {
                        "id": "extract",
                        "run": {"type": "process", "command": ["python", "extract.py"]},
                    },
                    {
                        "id": "load",
                        "run": {"type": "k8s", "image": "etl:1.4", "namespace": "data"},
                        "depends_on": ["extract"],
                        "outputs": ["lake/orders"],
                        "retries": 5,
                    },
                ],
            },
        )

    def test_dependencies_by_arrows_or_after(self) -> None:
        d = dag("d")
        a = d.task("a", empty())
        b = d.task("b", empty())
        c = d.task("c", empty())
        e = d.task("e", empty(), after=[c])
        a >> [b, c]
        [b, c] >> d.task("f", empty())
        e.after(a, "b")
        deps = {t["id"]: t.get("depends_on", []) for t in d.to_dict()["tasks"]}
        self.assertEqual(
            deps,
            {"a": [], "b": ["a"], "c": ["a"], "e": ["c", "a", "b"], "f": ["b", "c"]},
        )
        # `a >> b` is `b`, so chains read left to right.
        g = d.task("g", empty())
        h = d.task("h", empty())
        self.assertIs(a >> g >> h, h)
        self.assertEqual(d.to_dict()["tasks"][-1].get("depends_on"), ["g"])

    def test_a_dependency_is_listed_once(self) -> None:
        d = dag("d")
        a = d.task("a", empty())
        b = d.task("b", empty(), depends_on=["a"])
        a >> b
        b.after(a)
        self.assertEqual(d.to_dict()["tasks"][1].get("depends_on"), ["a"])

    def test_mistakes_are_refused_where_they_are_made(self) -> None:
        d = dag("d")
        d.task("a", empty())
        with self.assertRaisesRegex(ValueError, "`a` twice"):
            d.task("a", empty())
        other = dag("other").task("x", empty())
        with self.assertRaisesRegex(ValueError, "another DAG"):
            d.task("b", empty(), after=[other])

    def test_partitions_and_asset_schedules(self) -> None:
        self.assertEqual(daily("2026-01-01"), {"daily": {"start": "2026-01-01"}})
        self.assertEqual(hourly("2026-01-01T00:00:00Z"), {"hourly": {"start": "2026-01-01T00:00:00Z"}})
        self.assertEqual(
            cron_windows("0 */6 * * *", "2026-01-01"),
            {"cron": {"schedule": "0 */6 * * *", "start": "2026-01-01"}},
        )
        self.assertEqual(static_keys("eu", "us"), {"static": ["eu", "us"]})
        self.assertEqual(on_assets("lake/orders"), {"assets": ["lake/orders"]})
        self.assertEqual(
            on_assets("lake/orders", "lake/fx", mapping="window"),
            {"assets": ["lake/orders", "lake/fx"], "mapping": "window"},
        )
        d = dag("d", schedule="partitions", partitions=daily("2026-01-01"), catchup=True)
        self.assertEqual(d.to_dict().get("partitions"), {"daily": {"start": "2026-01-01"}})

    def test_emit_prints_the_dag_as_json(self) -> None:
        d = dag("d", description="for sewers")
        d.task("t", empty())
        out = io.StringIO()
        d.emit(out)
        self.assertEqual(
            json.loads(out.getvalue()),
            {"name": "d", "description": "for sewers", "tasks": [{"id": "t", "run": {"type": "empty"}}]},
        )
        self.assertTrue(out.getvalue().endswith("\n"))

    def test_the_dict_is_a_copy(self) -> None:
        d = dag("d")
        d.task("t", empty())
        d.to_dict()["tasks"].clear()
        self.assertEqual(len(d.to_dict()["tasks"]), 1)


if __name__ == "__main__":
    unittest.main()
