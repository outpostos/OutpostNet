import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("capacity", Path(__file__).with_name("with-runner-capacity.py"))
capacity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capacity)


class RunnerCapacityTest(unittest.TestCase):
    def test_equal_load_waits_and_failing_command_runs_once(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "calls"
            command = [sys.executable, "-c", "from pathlib import Path; import sys; p=Path(sys.argv[1]); p.write_text(p.read_text()+'call' if p.exists() else 'call'); raise SystemExit(7)", str(output)]
            with patch.object(capacity.sys, "platform", "darwin"), \
                 patch.object(capacity, "LOCK", Path(directory) / "lock"), \
                 patch.object(capacity.os, "cpu_count", return_value=4), \
                 patch.object(capacity.os, "getloadavg", side_effect=[(4, 0, 0), (3.5, 0, 0)]), \
                 patch.object(capacity.time, "sleep") as sleep:
                self.assertEqual(capacity.run(command), 7)
                sleep.assert_called_once()
            self.assertEqual(output.read_text(), "call")

    def test_unavailable_capacity_never_executes_command(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(capacity.sys, "platform", "darwin"), \
             patch.object(capacity, "LOCK", Path(directory) / "lock"), \
             patch.object(capacity.os, "cpu_count", return_value=4), \
             patch.object(capacity.os, "getloadavg", side_effect=OSError("unavailable")), \
             patch.object(capacity.time, "monotonic", side_effect=[0, 2701]), \
             patch.object(capacity.subprocess, "run") as execute:
            with self.assertRaises(RuntimeError):
                capacity.run(["must-not-run"])
            execute.assert_not_called()

    def test_linux_preserves_command_status_without_capacity_wait(self):
        with patch.object(capacity.sys, "platform", "linux"), \
             patch.object(capacity.os, "getloadavg") as load:
            self.assertEqual(capacity.run([sys.executable, "-c", "raise SystemExit(7)"]), 7)
            load.assert_not_called()


if __name__ == "__main__":
    unittest.main()
