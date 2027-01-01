"""Fast checks of the fixed-cut oracle and counter interpretation."""
import unittest
from unittest.mock import patch

if __package__:
    from . import marker_sweep as sweep
else:
    import marker_sweep as sweep


class MarkerSweep(unittest.TestCase):
    def test_snapshots(self):
        old = sweep.snapshot(lambda _: ["20:24:20,21,23"])
        new = sweep.snapshot(lambda _: ["21:27:21,26"])
        self.assertEqual(sweep.candidates(old, new), [20, 23, 24, 25])
        self.assertEqual(sweep.candidates(new, sweep.snapshot(lambda _: ["27:27:"])), [21, 26])
        self.assertEqual(sweep.candidates(new, new), [])
        with self.assertRaises(ValueError):
            sweep.candidates(new, old)

    def test_index_entries_include_invisible(self):
        def read(counters):
            answers = iter([[], ["1|3|3|2"], ["1|-1"], [counters], [], ["1|65536"]])
            return sweep.probe(lambda _: next(answers), "rescan", None)[1]

        info = read("2|11|4|2")
        self.assertEqual((info["logical_seeks"], info["index_entries"], info["marker_rows"]),
                         (1, 8, 1))
        for bad in ("1|4|4|3", "2|11|3|2", "2|3|4|2"):
            with self.assertRaises(RuntimeError):
                read(bad)

    def resolved(self, found, source=("-2|0", "-3|3"), lookup=(), inbox=("1|-1", "3|-3")):
        def sql(statement):
            if "FROM inbox" in statement:
                return inbox
            if "pg_total_relation_size" in statement:
                return ["8192"]
            if "WHERE" in statement:
                return lookup
            return source

        image = {-1: 0, -2: 0, -3: 3}
        with patch.object(sweep, "probe", return_value=(found, {"retained_rows": 0}, None)):
            sweep.cut(sql, 3, {3}, {"consume": image}, None, True)
        return image

    def test_late_delete_and_rollback(self):
        self.assertEqual(self.resolved([(1, -1)]), {-2: 0, -3: 3})
        for bad in ([], [(2, -2)], [(1, -2)], [(1, -1)] * 2):
            with self.assertRaises(ValueError):
                self.resolved(bad)

    def test_detects_reader_and_transfer_errors(self):
        for bad in ({"source": ["-2|0", "-3|4"]}, {"source": ["-2|0", "-3|3", "-4|0"]},
                    {"lookup": ["-1|0"]}, {"inbox": ["1|-1"]}):
            with self.assertRaises(ValueError):
                self.resolved([(1, -1)], **bad)


if __name__ == "__main__":
    unittest.main()
