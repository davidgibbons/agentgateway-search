"""Negative controls for the observations used by the candidate gate."""
import unittest

from run import ambiguous, dispatched_once, expired, visible_hits


class GuardrailControls(unittest.TestCase):
    def test_dispatch_without_gateway_evidence(self):
        with self.assertRaisesRegex(AssertionError, "gateway call"):
            dispatched_once([], "caller", "private_count", 1)

    def test_dispatch_as_other_caller(self):
        with self.assertRaisesRegex(AssertionError, "gateway call"):
            dispatched_once(["jwt.sub=someone-else gen_ai.tool.name=private_count"], "caller", "private_count", 1)

    def test_reused_privileged_catalog(self):
        with self.assertRaisesRegex(AssertionError, "Unauthorized hit"):
            visible_hits([{"name": "private_count", "inputSchema": {}}], {"shared_echo": {}})

    def test_expired_cache_success(self):
        with self.assertRaisesRegex(AssertionError, "Expired authority"):
            expired({"result": {"matches": []}})

    def test_replayed_call(self):
        with self.assertRaisesRegex(AssertionError, "exactly once"):
            ambiguous({"error": {"message": "outcome unknown"}}, effects=2, calls=2)


if __name__ == "__main__":
    unittest.main()
