import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("local_gate", Path(__file__).with_name("local-test-gate.py"))
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


class LocalTimingGateTest(unittest.TestCase):
    def run_gate(self, loads, code=0):
        with patch.object(gate.subprocess, "check_output", return_value="4\n"), \
             patch.object(gate.os, "getloadavg", side_effect=[(n, 0, 0) for n in loads]):
            return gate.run([sys.executable, "-c", f"raise SystemExit({code})"], interval=10)

    def test_below_capacity_preserves_failure(self):
        report = self.run_gate([1, 2], code=3)
        self.assertEqual((report["timing_verdict"], report["command_exit_code"]), ("fail", 3))

    def test_below_capacity_pass(self):
        self.assertEqual(self.run_gate([1, 2])["timing_verdict"], "pass")

    def test_equal_or_over_capacity_invalidates_even_success(self):
        for loads in ([4, 1], [1, 92.8]):
            report = self.run_gate(loads)
            self.assertEqual((report["timing_verdict"], report["command_exit_code"]), ("invalid", 0))

    def test_mid_run_overload_is_retained_after_recovery(self):
        child = unittest.mock.Mock()
        child.wait.side_effect = [subprocess.TimeoutExpired("test", 1), 0]
        with patch.object(gate.subprocess, "Popen", return_value=child):
            report = self.run_gate([1, 5, 1])
        self.assertEqual(report["timing_verdict"], "invalid")
        self.assertEqual([s["load_1m"] for s in report["load_samples"]], [1, 5, 1])

    def test_unreadable_load_is_invalid(self):
        with patch.object(gate.subprocess, "check_output", side_effect=["4\n", OSError("unavailable"), OSError("unavailable")]), \
             patch.object(gate.os, "getloadavg", side_effect=OSError("unavailable")):
            report = gate.run([sys.executable, "-c", "pass"], interval=10)
        self.assertEqual(report["timing_verdict"], "invalid")

    def test_macos_records_load_without_nproc(self):
        with patch.object(gate.subprocess, "check_output", side_effect=[FileNotFoundError(), "4\n"]), \
             patch.object(gate.os, "getloadavg", side_effect=[(1.5, 1, 1), (4, 1, 1)]):
            report = gate.run([sys.executable, "-c", "pass"], interval=10)
        self.assertEqual(report["nproc"], 4)
        self.assertEqual([s["load_1m"] for s in report["load_samples"]], [1.5, 4])
        self.assertEqual(report["timing_verdict"], "invalid")

    def test_invalid_timing_preserves_functional_status_but_blocks_qualification(self):
        with tempfile.TemporaryDirectory() as tmp:
            for functional, code, expected in [(True, 0, 0), (True, 3, 3), (False, 0, 2)]:
                args = ["local-test-gate.py", "--report", str(Path(tmp) / "report.json")]
                if functional:
                    args.append("--functional")
                args.extend(["--", "test-command"])
                report = {"timing_verdict": "invalid", "command_exit_code": code}
                with patch.object(gate.sys, "argv", args), patch.object(gate, "run", return_value=report), \
                     patch.dict(gate.os.environ, {"GITHUB_STEP_SUMMARY": ""}):
                    self.assertEqual(gate.main(), expected)

    def test_macos_sysctl_load_fallback(self):
        with patch.object(gate.subprocess, "check_output", side_effect=[FileNotFoundError(), "4\n", "{ 1.25 2.50 3.00 }", "{ 2.25 2.50 3.00 }"]), \
             patch.object(gate.os, "getloadavg", side_effect=OSError("unavailable")):
            report = gate.run([sys.executable, "-c", "pass"], interval=10)
        self.assertEqual([s["load_1m"] for s in report["load_samples"]], [1.25, 2.25])
        self.assertEqual(report["timing_verdict"], "pass")


if __name__ == "__main__":
    unittest.main()
