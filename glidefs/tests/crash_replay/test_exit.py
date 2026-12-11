"""The run's exit status: any FAIL, RECOVERY_FAIL or INVALID fails it. Run: python3 -m unittest test_exit (no root, no devices)."""
import unittest

from crash_replay import bad_states


def row(**k):
    return {"PASS": 0, "FAIL": 0, "RECOVERY_FAIL": 0, "INVALID": 0, **k}


class Exit(unittest.TestCase):
    def test_clean(self):
        self.assertEqual(bad_states([row(PASS=201)]), 0)

    def test_an_all_invalid_run_fails(self):
        self.assertEqual(bad_states([row(INVALID=201)]), 201)

    def test_one_invalid_among_passes_fails(self):
        self.assertEqual(bad_states([row(PASS=200, INVALID=1)]), 1)

    def test_fail_and_recovery_fail_fail(self):
        self.assertEqual(bad_states([row(PASS=1, FAIL=1), row(RECOVERY_FAIL=2)]), 3)


if __name__ == "__main__":
    unittest.main()
