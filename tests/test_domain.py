import json
import unittest

from domain import decode, events, rules


class Test(unittest.TestCase):
    def test_replay(self):
        a = list(events(1000, "a", 100))
        b = list(events(1000, "b"))
        self.assertEqual([e["event_id"] for e in a], [e["event_id"] for e in b])
        self.assertEqual(sum("amount" not in e["payload"] for e in a), 10)
        self.assertEqual(decode(json.dumps(a[0]))["amount"], 983964)
        with self.assertRaises(KeyError):
            decode(json.dumps(a[-1]))

    def test_no_leakage(self):
        e = list(events(3, "test"))[-1]
        a = decode(json.dumps(e))
        e["label"] = 0
        self.assertEqual(a["alerts"], decode(json.dumps(e))["alerts"])
        self.assertEqual(a["alerts"], ["DRAIN"])
        self.assertEqual(
            rules(dict(kind="TRANSFER", before=0, after=0, amount=100000000)),
            ["LARGE", "OVER"],
        )

    def test_schema(self):
        e = next(events(1, "schema"))
        for key, value in (("schema_version", True), ("label", False),
                           ("event_time", "2024-01-01"), ("event_id", "")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                decode(json.dumps({**e, key: value}))
        for key, value in (("step", 0), ("amount", -1), ("amount", True)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                decode(json.dumps({**e, "payload": {**e["payload"], key: value}}))

    def test_step_boundary(self):
        rows = list(events(2709, "boundary"))
        self.assertEqual(len(rows), 2709)
        self.assertEqual(rows[-2]["event_time"], "2024-01-01T00:45:07+00:00")
        self.assertEqual(rows[-1]["event_time"], "2024-01-01T01:00:00+00:00")
