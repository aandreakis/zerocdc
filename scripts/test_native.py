import unittest

import native


def sample():
    docs = [dict(_id="4", _source=dict(id=4, status="paid", amount=41, day="2026-05-02"))]
    return {"total": {"value": 1, "relation": "eq"}, "hits": docs}


class NativeReaders(unittest.TestCase):
    def test_replacement_delete_insert_and_late_writer(self):
        def image(phase, service="search"):
            return {row[0]: row[1:] for row in native.expected(phase, service)}
        initial = image("bootstrap")
        changed = image("change")
        self.assertEqual(set(initial) - set(changed), set(range(1, 257, 16)))
        self.assertEqual(set(changed) - set(initial), set(range(257, 273)))
        self.assertEqual({k for k in changed.keys() & initial.keys() if changed[k] != initial[k]},
                         set(range(4, 257, 4)))
        for phase, wrong in [("silent", {4, 252, 999}), ("point", {252, 999}),
                             ("scheduled", set())]:
            after = image(phase)
            self.assertEqual({k for k, row in after.items() if row != changed.get(k)}, wrong)
            for name in ("pg", "warehouse", "mysql"):
                self.assertEqual(image(phase, name), changed)

    def test_truncated_and_misidentified_results(self):
        self.assertEqual(list(native.decode_search(sample())), [(4, "paid", 41, "2026-05-02")])
        hits = sample()
        hits["total"]["relation"] = "gte"
        with self.assertRaisesRegex(ValueError, "truncated"):
            list(native.decode_search(hits))
        hits = sample()
        hits["hits"][0]["_id"] = "04"
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            list(native.decode_search(hits))

    def test_recorded_pass_timer_and_receipt_evidence(self):
        import report
        for cut, field, message in [(2, "barrier", "fresh passes"), (4, "boundary", "timer window"),
                                    (4, "receipt", "point receipt"), (5, "sweep", "scheduled coverage")]:
            with self.subTest(field=field):
                cuts = report.records("benchmarks/observations/native.ndjson")
                item = cuts[cut]
                if field == "barrier":
                    item["event_scan"] = item["scans"] - 2
                elif field == "boundary":
                    item["confirmed_ms"] = item["timer_due_ms"]
                elif field == "receipt":
                    item["point_receipt"]["request"]["scope"]["high"] += 1
                else:
                    item["routes"]["search"]["coverage_age_ms"] = item["sampled_ms"]
                with self.assertRaisesRegex(ValueError, message):
                    native.validate(cuts)

    def test_recorded_run_needs_independent_cuts(self):
        import report
        cuts = report.records("benchmarks/observations/native.ndjson")
        native.validate(cuts)
        silent, point = cuts[3:5]
        key = "search"
        original = point["sha256"][key]
        point["sha256"][key] = silent["sha256"][key]
        with self.assertRaisesRegex(ValueError, "reader image"):
            native.validate(cuts)
        point["sha256"][key] = original
        point["routes"]["pg"]["published"] += 1
        with self.assertRaisesRegex(ValueError, "unexpected delivery"):
            native.validate(cuts)

    def test_format3_allows_null_coverage_age_except_search_scheduled(self):
        import report
        cuts = report.records("benchmarks/observations/native.ndjson")
        for item in cuts[1:]:
            for name, route in item["routes"].items():
                if not (item["phase"] == "scheduled" and name == "search"):
                    route["coverage_age_ms"] = None
        native.validate(cuts)
        cuts[-1]["routes"]["search"]["coverage_age_ms"] = None
        with self.assertRaisesRegex(ValueError, "scheduled coverage"):
            native.validate(cuts)
