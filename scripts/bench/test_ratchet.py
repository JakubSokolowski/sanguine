#!/usr/bin/env python3
"""Unit tests for benchmark baseline comparison and ratchet gate semantics."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_bench  # noqa: E402


class RatchetGateTests(unittest.TestCase):
    def _write_baseline(self, results: dict) -> Path:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        p = Path(td.name) / "baseline.json"
        p.write_text(
            json.dumps({"system": {"git_commit": "abc1234"}, "results": results}),
            encoding="utf-8",
        )
        return p

    def test_clean_pass(self) -> None:
        base = self._write_baseline(
            {
                "sanguine": {
                    "get-4k": {
                        "primary_op": "GET",
                        "errors": 0,
                        "ops": {"GET": {"obj_s": 1000.0, "p50_ms": 1.0, "p99_ms": 3.0}},
                    }
                }
            }
        )
        cur = {
            "sanguine": {
                "get-4k": {
                    "primary_op": "GET",
                    "errors": 0,
                    "ops": {"GET": {"obj_s": 960.0, "p50_ms": 1.1, "p99_ms": 3.2}},
                }
            }
        }
        _, failures = run_bench.evaluate_compare_and_ratchet(
            base, ["sanguine"], ["get-4k"], cur, ratchet_pct=15.0
        )
        self.assertEqual(failures, [])

    def test_missing_baseline_row_and_errors_fail(self) -> None:
        base = self._write_baseline({})
        cur = {
            "sanguine-jbod4-ec": {
                "get-4k": {
                    "primary_op": "GET",
                    "errors": 1,
                    "ops": {"GET": {"obj_s": 500.0, "p50_ms": 2.0, "p99_ms": 5.0}},
                }
            }
        }
        _, failures = run_bench.evaluate_compare_and_ratchet(
            base, ["sanguine-jbod4-ec"], ["get-4k"], cur, ratchet_pct=15.0
        )
        self.assertTrue(any("errors=1" in f for f in failures), failures)
        self.assertTrue(any("missing baseline row" in f for f in failures), failures)
        self.assertTrue(any("no benchmark rows were compared" in f for f in failures), failures)

    def test_empty_op_metrics_fail(self) -> None:
        base = self._write_baseline(
            {
                "sanguine": {
                    "get-4k": {
                        "primary_op": "GET",
                        "errors": 0,
                        "ops": {"GET": {"obj_s": 1000.0, "p50_ms": 1.0, "p99_ms": 3.0}},
                    }
                }
            }
        )
        cur = {
            "sanguine": {
                "get-4k": {
                    "primary_op": "GET",
                    "errors": 0,
                    "ops": {},
                }
            }
        }
        _, failures = run_bench.evaluate_compare_and_ratchet(
            base, ["sanguine"], ["get-4k"], cur, ratchet_pct=15.0
        )
        self.assertTrue(any("missing throughput metric" in f for f in failures), failures)

    def test_throughput_regression_fails(self) -> None:
        base = self._write_baseline(
            {
                "sanguine": {
                    "get-4k": {
                        "primary_op": "GET",
                        "errors": 0,
                        "ops": {"GET": {"obj_s": 1000.0, "p50_ms": 1.0, "p99_ms": 3.0}},
                    }
                }
            }
        )
        cur = {
            "sanguine": {
                "get-4k": {
                    "primary_op": "GET",
                    "errors": 0,
                    "ops": {"GET": {"obj_s": 700.0, "p50_ms": 1.0, "p99_ms": 3.0}},
                }
            }
        }
        _, failures = run_bench.evaluate_compare_and_ratchet(
            base, ["sanguine"], ["get-4k"], cur, ratchet_pct=15.0
        )
        self.assertTrue(any("throughput" in f for f in failures), failures)

    def test_missing_latency_fails(self) -> None:
        base = self._write_baseline(
            {
                "sanguine": {
                    "get-4k": {
                        "primary_op": "GET",
                        "errors": 0,
                        "ops": {"GET": {"obj_s": 1000.0, "p50_ms": 1.0, "p99_ms": 3.0}},
                    }
                }
            }
        )
        cur = {
            "sanguine": {
                "get-4k": {
                    "primary_op": "GET",
                    "errors": 0,
                    "ops": {"GET": {"obj_s": 1000.0}},
                }
            }
        }
        _, failures = run_bench.evaluate_compare_and_ratchet(
            base, ["sanguine"], ["get-4k"], cur, ratchet_pct=15.0
        )
        self.assertTrue(any("p50 missing in current run" in f for f in failures), failures)
        self.assertTrue(any("p99 missing in current run" in f for f in failures), failures)


if __name__ == "__main__":
    unittest.main()
