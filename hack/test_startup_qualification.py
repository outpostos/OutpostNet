import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('startup', Path(__file__).with_name('startup-qualification.py'))
startup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(startup)


class StartupQualificationTests(unittest.TestCase):
    def test_missing_or_duplicate_first_response_invalidates_attempt(self):
        sample = {'class': 'P0', 'sequence': 0, 'wall_ns': 510000000, 'result': 'remote-response'}
        event = json.dumps({'Output': 'NET-3B-LAT sample ' + json.dumps(sample) + '\n'}) + '\n'
        self.assertEqual(startup.parse_attempt(event, 1)['latency_failures'], 1)
        self.assertTrue(startup.parse_attempt('', 1)['integrity_error'])
        self.assertTrue(startup.parse_attempt(event + event, 1)['integrity_error'])

    def test_split_test2json_output_is_reassembled(self):
        sample = {'class': 'P0', 'sequence': 0, 'wall_ns': 510000000, 'result': 'remote-response'}
        text = 'NET-3B-LAT sample ' + json.dumps(sample) + '\n'
        events = [json.dumps({'Output': text[:40]}), json.dumps({'Output': text[40:]})]
        self.assertEqual(startup.parse_attempt('\n'.join(events), 1)['first_p0'], sample)

    def test_non_latency_failure_is_retained(self):
        sample = {'class': 'P0', 'sequence': 0, 'wall_ns': 200000000, 'result': 'context deadline exceeded'}
        event = json.dumps({'Output': 'NET-3B-LAT sample ' + json.dumps(sample) + '\n'}) + '\n'
        result = startup.parse_attempt(event, 1)
        self.assertEqual(result['exit_code'], 1)
        self.assertEqual(result['latency_failures'], 0)
        self.assertEqual(result['first_p0']['result'], sample['result'])

    def test_two_sided_fisher_matches_architect_small_sample(self):
        self.assertAlmostEqual(startup.fisher(0, 200, 2, 200), 0.4987468671679198)
        self.assertLess(startup.fisher(0, 2000, 20, 2000), 0.01)
        self.assertEqual(startup.fisher(0, 2000, 0, 2000), 1.0)

    def test_alternation_balances_first_source(self):
        self.assertEqual(startup.order(1, 1), ['main', 'pr'])
        self.assertEqual(startup.order(1, 2), ['pr', 'main'])
        self.assertEqual(startup.order(2, 1), ['pr', 'main'])


if __name__ == '__main__':
    unittest.main()
