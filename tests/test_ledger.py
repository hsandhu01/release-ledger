import contextlib
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from release_ledger.__main__ import demonstration, main
from release_ledger.policy import evaluate, wilson
from release_ledger.store import Ledger, read_csv, validate_sample


def samples(stage=1, candidate_errors=2, latency=190):
    return [{"sample_id": f"s{stage}-{variant}-{index}", "stage": stage, "variant": variant,
             "status": 500 if index < (5 if variant == "baseline" else candidate_errors) else 200,
             "latency_ms": 200 if variant == "baseline" else latency}
            for variant in ("baseline", "candidate") for index in range(500)]


class PolicyTests(unittest.TestCase):
    def test_no_samples_hold(self):
        self.assertEqual(evaluate([])["reason"], "insufficient_samples")

    def test_healthy_samples_pass(self):
        self.assertEqual(evaluate(samples())["action"], "promote")

    def test_latency_regression_aborts(self):
        self.assertEqual(evaluate(samples(latency=400))["reason"], "latency_regression")

    def test_error_regression_aborts_without_latency_regression(self):
        self.assertEqual(evaluate(samples(candidate_errors=100))["reason"], "error_regression")

    def test_intermediate_error_evidence_holds(self):
        result = evaluate(samples(candidate_errors=15))
        self.assertEqual(result["action"], "hold")
        self.assertEqual(result["reason"], "inconclusive_error_rate")

    def test_wilson_reference_and_extremes(self):
        self.assertAlmostEqual(wilson(50, 100)["low"], 0.4038315, places=6)
        self.assertIsNone(wilson(0, 0))
        self.assertGreater(wilson(0, 100)["high"], 0)


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.ledger = Ledger()
        self.state = self.ledger.create("checkout", "v1", "v2")

    def tearDown(self):
        self.ledger.close()

    def test_stage_progression_requires_fresh_samples(self):
        for stage in (1, 5, 25, 100):
            self.assertEqual(self.ledger.evaluate(self.state["id"])["action"], "hold")
            imported = self.ledger.ingest(self.state["id"], samples(stage))
            result = self.ledger.apply(self.state["id"], imported["state"]["revision"])
            self.assertEqual(result["evaluation"]["action"], "promote")
        self.assertEqual(result["state"]["status"], "promoted")
        self.assertEqual(result["state"]["stable"], "v2")
        self.assertEqual(self.ledger.audit(self.state["id"])["samples"], 4000)

    def test_reimport_is_idempotent_and_conflicts_roll_back_entire_batch(self):
        first = self.ledger.ingest(self.state["id"], samples())
        retry = self.ledger.ingest(self.state["id"], samples())
        self.assertEqual(retry["added"], 0)
        self.assertEqual(retry["state"]["revision"], first["state"]["revision"])
        fresh = {**samples()[0], "sample_id": "new"}
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            self.ledger.ingest(self.state["id"], [fresh, {**samples()[0], "status": 503}])
        self.assertEqual(len(self.ledger.samples(self.state["id"])), 1000)

    def test_stale_revision_does_not_mutate_state(self):
        self.ledger.ingest(self.state["id"], samples())
        with self.assertRaisesRegex(ValueError, "Stale"):
            self.ledger.apply(self.state["id"], self.state["revision"])
        self.assertEqual(self.ledger.state(self.state["id"])["traffic_percent"], 1)

    def test_abort_preserves_stable_and_stops_new_samples(self):
        result = self.ledger.apply(self.state["id"], self.state["revision"], "Customer impact observed")
        self.assertEqual(result["state"]["stable"], "v1")
        self.assertEqual(result["state"]["traffic_percent"], 0)
        with self.assertRaisesRegex(ValueError, "currently collecting"):
            self.ledger.ingest(self.state["id"], samples())
        with self.assertRaisesRegex(ValueError, "terminal"):
            self.ledger.apply(self.state["id"], result["state"]["revision"])

    def test_storage_failure_rolls_back_samples_and_projection(self):
        self.ledger.db.execute("CREATE TRIGGER fail_audit BEFORE INSERT ON audit BEGIN SELECT RAISE(ABORT, 'storage fault'); END")
        with self.assertRaisesRegex(sqlite3.Error, "storage fault"):
            self.ledger.ingest(self.state["id"], samples())
        self.assertEqual(self.ledger.samples(self.state["id"]), [])
        self.assertEqual(self.ledger.state(self.state["id"]), self.state)

    def test_audit_detects_modified_samples_and_state(self):
        self.ledger.ingest(self.state["id"], samples())
        self.assertTrue(self.ledger.audit(self.state["id"])["matched"])
        self.ledger.db.execute("UPDATE samples SET latency_ms=999 WHERE sample_id=?", (samples()[0]["sample_id"],))
        with self.assertRaisesRegex(ValueError, "samples differ"):
            self.ledger.audit(self.state["id"])

    def test_restart_recovers_state_and_duplicate_detection(self):
        with tempfile.TemporaryDirectory() as directory:
            filename = str(Path(directory) / "state.sqlite")
            ledger = Ledger(filename)
            state = ledger.create("api", "v1", "v2")
            ledger.ingest(state["id"], samples())
            ledger.close()
            recovered = Ledger(filename)
            try:
                self.assertEqual(recovered.ingest(state["id"], samples())["added"], 0)
                self.assertTrue(recovered.audit(state["id"])["matched"])
            finally:
                recovered.close()

    def test_unsafe_or_invalid_samples_are_rejected(self):
        for patch in ({"status": True}, {"latency_ms": float("nan")}, {"latency_ms": -1}, {"latency_ms": True}, {"variant": "unknown"}, {"sample_id": "../bad"}, {"extra": "field"}):
            with self.assertRaises(ValueError):
                validate_sample({**samples()[0], **patch})


class CLITests(unittest.TestCase):
    def test_demo_runs_csv_pipeline_and_both_terminal_outcomes(self):
        report = demonstration()
        self.assertTrue(report["passed"])
        self.assertEqual(report["healthy"]["status"], "promoted")
        self.assertEqual(report["healthy"]["audit"]["samples"], 4800)
        self.assertEqual(report["regression"]["stable"], "v2.0.0")

    def test_invalid_csv_schema_and_invalid_command_report_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "bad.csv"
            file.write_text("sample_id,sample_id\nx,y\n")
            with self.assertRaisesRegex(ValueError, "headers"):
                read_csv(file)
        capture = io.StringIO()
        with contextlib.redirect_stderr(capture):
            result = main(["--database", ":memory:", "create", "--service", "x", "--stable", "v1", "--candidate", "v1"])
        self.assertEqual(result, 2)
        self.assertIn("must differ", capture.getvalue())

    def test_module_entrypoint_runs_in_a_fresh_process(self):
        result = subprocess.run([sys.executable, "-m", "release_ledger", "--database", ":memory:", "create", "--service", "api", "--stable", "v1", "--candidate", "v2"], capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(result.stdout)["status"], "collecting")


if __name__ == "__main__":
    unittest.main()
