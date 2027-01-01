import gzip
import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

import mixed


def client_log(body):
    return io.StringIO("number of transactions actually processed: 2\n"
                       "number of failed transactions: 0 (0.0%)\nLATENCIES\n" + body)


class MixedTest(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.wait.return_value = 0

    def test_per_thread_logs_rebased_on_first_scheduled_transaction(self):
        batch = "0 1 70 0 15 40 20\n1 1 30 0 14 999990 13\n"
        with tempfile.TemporaryDirectory() as root:
            out = Path(root) / "trace.gz"
            data = mixed.foreground(self.client, client_log(batch), 120, out)
            self.assertEqual(data["commits"], 2)
            self.assertEqual(data["response_us"]["p50"], 30)
            self.assertEqual(data["service_us"]["p99"], 50)
            self.assertEqual(data["schedule_lag_us"]["p95"], 20)
            self.assertEqual(data["span_us"], 80)
            with gzip.open(out, "rt") as stream:
                self.assertEqual(stream.read(), "30 30 13\n80 70 20\n")
            with self.assertRaises(FileExistsError):
                mixed.foreground(self.client, client_log(batch), 120, out)

    def test_missing_or_inconsistent_records_fail(self):
        for row in ("", "1 2 13 0 15 0 19", "1 2 120 0 15 1000000 1"):
            with self.subTest(row=row), self.assertRaises(RuntimeError):
                mixed.foreground(self.client, client_log("0 1 10 0 15 0 2\n" + row), 1, None)

    def test_sampling_reads_committed_count(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            (path / "state").mkdir()
            with self.assertRaises(sqlite3.OperationalError):
                mixed.pages(path)
            with closing(sqlite3.connect(path / "state/hub.sqlite")) as db:
                db.execute("CREATE TABLE control(value TEXT)")
                value = {"tables": {"public.catalog": {"pages": 17}}}
                db.execute("INSERT INTO control VALUES (?)", (json.dumps(value),))
                db.commit()
                db.execute("DELETE FROM control")
                self.assertEqual(mixed.pages(path), 17)


if __name__ == "__main__":
    unittest.main()
