import importlib.util
import json
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location('peer_flow', Path(__file__).with_name('peer-flow-accounting.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class PeerFlowAccountingTests(unittest.TestCase):
    def test_partial_writes_and_receive_bytes_are_independent_with_zero_gaps(self):
        def line(kind, count, timestamp):
            return json.dumps(dict(msg='peer flow', node_id='a', event=dict(
                at=timestamp, flow=1, peer='b', service='state', direction='request',
                **{'class': 2}, kind=kind, bytes=count)))
        rows = list(module.aggregate([
            line('submitted', 100, '1970-01-01T00:00:09Z'),
            line('granted', 100, '1970-01-01T00:00:10.2Z'),
            line('written', 7, '1970-01-01T00:00:10.3Z'),
            line('received', 5, '1970-01-01T00:00:12.1Z'),
            line('received', 999, '1970-01-01T00:00:13Z'),
        ], 10, 13))
        self.assertEqual([(r['granted'], r['written'], r['received']) for r in rows],
                         [(100, 7, 0), (0, 0, 0), (0, 0, 5)])
        self.assertEqual(rows[0]['class'], 'P2')

    def test_native_text_logger_and_malformed_counter(self):
        event = dict(at='1970-01-01T00:00:10Z', flow=2, peer='b', service='pages',
                     direction='request', **{'class': 1}, kind='granted', bytes=4096)
        line = 'level=INFO msg="peer flow" node_id=a event=' + json.dumps(json.dumps(event))
        self.assertEqual(list(module.aggregate([line], 10, 11))[0]['granted'], 4096)
        event['bytes'] = -1
        with self.assertRaises(ValueError):
            list(module.aggregate([json.dumps(dict(msg='peer flow',node_id='a',event=event))], 10, 11))
