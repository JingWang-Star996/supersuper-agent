import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from ss_agent_lab import Queue, RUNNER, fixture_receipt


class Tests(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.path = Path(d.name) / "lab.sqlite"
        self.q = Queue(self.path)

    def claim(self, node="a", now=0):
        return self.q.claim(node, [RUNNER], now + 100, now)

    def test_deduplicate_across_tickets_and_restarts(self):
        a = self.q.register("issue:1/a", "v1", [1])
        q = Queue(self.path)
        self.assertEqual(a, q.register("issue:2/a", "v1", [1]))
        self.assertNotEqual(a, q.register("issue:1@edit2/a", "v2", [1]))
        with self.assertRaises(ValueError):
            q.register("issue:1/a", "v1", [2])

    def test_concurrent_ingress(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            ids = list(pool.map(lambda i: self.q.register(f"issue:{i}", "v1", [7]), range(12)))
        self.assertEqual(len(set(ids)), 1)
        self.assertEqual(len(self.q.events()), 1)

    def test_atomic_lease(self):
        self.q.register("a", "v1", [1])
        with ThreadPoolExecutor(max_workers=6) as pool:
            leases = list(pool.map(self.claim, map(str, range(12))))
        self.assertEqual(sum(x is not None for x in leases), 1)

    def test_readiness_age_and_slot(self):
        self.q.register("a", "v1", [1])
        self.q.register("b", "v1", [2])
        self.assertIsNone(self.q.claim("a", [RUNNER], 2, 2))
        self.assertIsNone(self.q.claim("a", [], 100, 2))
        self.assertIsNotNone(self.claim())
        self.assertIsNone(self.claim())
        self.assertIsNotNone(self.claim("b"))

    def test_only_retry_missing_shard_and_reject_late(self):
        a = self.q.register("a", "v1", [1])
        b = self.q.register("b", "v1", [2])
        first, lost = self.claim("a"), self.claim("b")
        self.assertEqual(self.q.collect(fixture_receipt(first), 1), "accepted")
        self.q = Queue(self.path)
        replacement = self.claim("a", now=21)
        self.assertEqual(replacement["job"], b)
        self.assertEqual(self.q.collect(fixture_receipt(lost), 22), "rejected-binding")
        self.assertEqual(self.q.collect(fixture_receipt(replacement), 22), "accepted")
        self.assertEqual(self.q.states(), {a: "accepted", b: "accepted"})

    def test_second_timeout_blocks(self):
        job = self.q.register("a", "v1", [1])
        self.claim()
        self.claim("b", now=21)
        self.assertIsNone(self.claim("c", now=42))
        self.assertEqual(self.q.states()[job], "blocked")

    def test_exact_domain_check_and_binding(self):
        job = self.q.register("a", "v1", [2, 3])
        r = fixture_receipt(self.claim())
        self.assertEqual(self.q.collect({**r, "attempt": None}, 1), "rejected-binding")
        self.assertEqual(self.q.collect({**r, "input_sha256": "nonsense"}, 1), "rejected-binding")
        self.assertEqual(self.q.collect({**r, "sum": 4}, 1), "rejected-result")
        self.assertEqual(self.q.states()[job], "blocked")

    def test_accept_once(self):
        self.q.register("a", "v1", [2, 3])
        r = fixture_receipt(self.claim())
        self.assertEqual(self.q.collect(r, 1), "accepted")
        self.assertEqual(self.q.collect(r, 2), "already-accepted")
        self.assertEqual(sum(e["event"] == "accepted" for e in self.q.events()), 1)

    def test_expired_receipt_even_before_reassignment(self):
        self.q.register("a", "v1", [2, 3])
        self.assertEqual(self.q.collect(fixture_receipt(self.claim()), 20), "rejected-stale")


if __name__ == "__main__":
    unittest.main()

