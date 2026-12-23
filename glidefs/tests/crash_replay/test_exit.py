"""The run's exit status (any FAIL, RECOVERY_FAIL or INVALID fails it) and which writes a crash state may hold. Run: python3 -m unittest test_exit (no root, no devices)."""
import unittest

from crash_replay import LOG_FLUSH, LOG_FUA, LOG_MARK, bad_states, rand_end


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


class RandEnd(unittest.TestCase):
    def test_a_write_behind_a_fua_write_after_the_crash_is_not_persisted(self):
        def entry(flags, n=4096):
            return (0, n // 512, flags, 0, n, None)
        # A flush, the journal commit it leads, a write issued once that answered, and the next flush.
        log = [entry(LOG_FLUSH, 0), entry(0), entry(LOG_FUA), entry(0), entry(LOG_FLUSH, 0)]
        self.assertEqual(rand_end(log, 0, 4), 2, "the crash is before the commit was done")
        self.assertEqual(rand_end(log, 1, 4), 2)
        self.assertEqual(rand_end(log, 2, 4), 4, "the commit is durable: the rest of the epoch is any half")
        self.assertEqual(rand_end([entry(0), entry(LOG_MARK | LOG_FUA, 0), entry(0)], 0, 2), 2, "a mark is no write")


if __name__ == "__main__":
    unittest.main()
