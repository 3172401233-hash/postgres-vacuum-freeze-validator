import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from postgres_vacuum_freeze_validator.acceptance import build_acceptance_report, main
from postgres_vacuum_freeze_validator.performance import evaluate_slo, run_measured_benchmark


class SloTests(unittest.TestCase):
    def test_deterministic_slo_meets_exact_task_gates(self) -> None:
        slo = evaluate_slo(seed=20261212)
        self.assertGreaterEqual(slo["throughput_ratio"], 0.75)
        self.assertLessEqual(slo["p99_overhead_ratio"], 1.20)
        self.assertTrue(slo["throughput_pass"])
        self.assertTrue(slo["p99_pass"])

    def test_measured_threaded_reads_have_no_failures(self) -> None:
        measured = run_measured_benchmark(seed=3, requests=200, workers=4)
        self.assertEqual(measured["failure_count"], 0)
        self.assertEqual(measured["success_count"], 400)
        self.assertGreater(measured["baseline_rps"], 0)
        self.assertGreater(measured["converged_rps"], 0)


class AcceptanceAndCliTests(unittest.TestCase):
    def test_quick_acceptance_report_passes_all_checks(self) -> None:
        report = build_acceptance_report(
            seed=20261212,
            quick=True,
            include_measured_benchmark=False,
        )
        self.assertTrue(report["success"], [check for check in report["checks"] if not check["passed"]])
        self.assertTrue(all(check["passed"] for check in report["checks"]))
        self.assertLessEqual(report["gates"]["recovery_max_ms"], 5_000)

    def test_cli_writes_json_and_result(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            report_path = Path(temporary) / "report.json"
            result_path = Path(temporary) / "result.json"
            exit_code = main(
                [
                    "--quick",
                    "--no-benchmark",
                    "--seed",
                    "42",
                    "--json",
                    str(report_path),
                    "--result",
                    str(result_path),
                ]
            )
            self.assertEqual(exit_code, 0)
            report = json.loads(report_path.read_text(encoding="utf-8"))
            result = json.loads(result_path.read_text(encoding="utf-8"))
            self.assertTrue(report["success"])
            self.assertTrue(result["passed"])
            self.assertEqual(result["gates"]["overall_passed"], True)

    def test_module_entrypoint_runs(self) -> None:
        root = Path(__file__).resolve().parents[1]
        process = subprocess.run(
            [sys.executable, "-m", "postgres_vacuum_freeze_validator", "--quick", "--no-benchmark", "--no-write"],
            cwd=root,
            text=True,
            capture_output=True,
            timeout=30,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertIn("success: True", process.stdout)


if __name__ == "__main__":
    unittest.main()
