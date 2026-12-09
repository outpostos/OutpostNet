import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('recovery', Path(__file__).with_name('resident-recovery.py'))
recovery = importlib.util.module_from_spec(spec)
spec.loader.exec_module(recovery)


class RecoveryQualificationTests(unittest.TestCase):
    def event(self, **changes):
        sample = dict(bytes_per_second=750000, udp_ip_overhead_bytes=28,
                      first_p0_ns=1000000, ready_to_response_ns=2000000,
                      link_recovery_to_ready_ns=3000000, setup_ns=2000000)
        sample.update(changes)
        return json.dumps({'Output': 'NET-111 recovery ' + json.dumps(sample) + '\n'}) + '\n'

    def test_missing_and_duplicate_samples_fail_integrity_without_discarding(self):
        self.assertTrue(recovery.parse('', 0)['integrity_error'])
        record = recovery.parse(self.event() * 2, 1)
        self.assertTrue(record['integrity_error'])
        self.assertEqual(len(record['all_samples']), 2)
        self.assertEqual(record['exit_code'], 1)

    def test_rate_and_both_latency_budgets_are_checked(self):
        self.assertFalse(recovery.parse(self.event(), 0)['integrity_error'])
        self.assertTrue(recovery.parse(self.event(bytes_per_second=1000000), 0)['integrity_error'])
        record = recovery.parse(self.event(ready_to_response_ns=500000001,
                                          link_recovery_to_ready_ns=2000000001), 1)
        self.assertEqual(record['budget_failures'], ['ready_to_response_ns', 'link_recovery_to_ready_ns'])

    def test_split_output_is_reassembled_and_process_failure_retained(self):
        output = json.loads(self.event())['Output']
        raw = '\n'.join(json.dumps({'Output': chunk}) for chunk in (output[:40], output[40:]))
        record = recovery.parse(raw, 2)
        self.assertFalse(record['integrity_error'])
        self.assertEqual(record['sample']['first_p0_ns'], 1000000)
        self.assertEqual(record['exit_code'], 2)


if __name__ == '__main__':
    unittest.main()
