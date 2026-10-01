"""context(): a task reading what sewers says about its attempt."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from sewers import AssetLocation, Context, Partition, context

# Written by sewers-sdkgen from TaskContext::context, so this checks the
# SDK against what sewers actually writes.
EXAMPLE = Path(__file__).resolve().parents[2] / "context-example.json"


def utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0,
        second: int = 0, microsecond: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, second, microsecond, tzinfo=timezone.utc)


class ContextTest(unittest.TestCase):
    def test_reads_the_file_sewers_writes(self) -> None:
        with mock.patch.dict(os.environ, {"SEWERS_CONTEXT": str(EXAMPLE)}):
            c = context()
        self.assertIsInstance(c, Context)
        self.assertEqual(c.run_id, "etl__2026-09-24")
        self.assertEqual(c.task_id, "load")
        self.assertEqual(c.try_number, 2)
        self.assertEqual(c.attempt_id, json.loads(EXAMPLE.read_text())["attempt_id"])
        # Nanoseconds cut to what a datetime holds.
        self.assertEqual(c.logical_time, utc(2026, 9, 24, 12, 0, 0, 123456))
        self.assertEqual(
            c.partition,
            Partition(
                key="2026-09-24",
                start=utc(2026, 9, 24),
                end=utc(2026, 9, 25),
            ),
        )
        self.assertEqual(c.params, {"days": "7", "mode": "full"})
        self.assertEqual(c.scratch_dir, "/sewers/scratch")
        # Where its outputs go and its inputs are, for this run.
        self.assertEqual(
            c.outputs,
            [
                AssetLocation(
                    key="marts/revenue",
                    partition="2026-09-24",
                    location="s3://marts/revenue/2026-09-24/",
                )
            ],
        )
        self.assertEqual(
            c.inputs,
            [
                AssetLocation(
                    key="lake/orders",
                    partition="2026-09-24",
                    location="s3://lake/orders/2026-09-24/",
                ),
                AssetLocation(key="ref/countries", partition=None, location=None),
            ],
        )
        self.assertEqual(c.output("marts/revenue").location, "s3://marts/revenue/2026-09-24/")
        with self.assertRaisesRegex(KeyError, "marts/nope"):
            c.output("marts/nope")

    def test_a_path_can_be_given(self) -> None:
        self.assertEqual(context(EXAMPLE).task_id, "load")

    def test_an_unpartitioned_run_has_no_partition(self) -> None:
        raw = json.loads(EXAMPLE.read_text())
        raw["partition"] = None
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "context.json"
            path.write_text(json.dumps(raw))
            self.assertIsNone(context(path).partition)

    def test_outside_a_task_it_says_so(self) -> None:
        env = {k: v for k, v in os.environ.items() if k != "SEWERS_CONTEXT"}
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(RuntimeError, "SEWERS_CONTEXT"):
                context()


if __name__ == "__main__":
    unittest.main()
