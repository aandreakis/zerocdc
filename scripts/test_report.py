import gzip
import json
from pathlib import Path
import tempfile
import unittest

import report


def stats(count, a=1, b=2):
    return dict(samples=count, p50=a, p95=b, p99=b, max=b)


def cut(missing=0, wrong=0, extra=0, size=2050):
    return dict(missing=missing, wrong=wrong, extra=extra,
                source_rows=size, target_rows=size - missing + extra,
                exact=(missing == wrong == extra == 0))


def trial():
    return dict(mode="Timestamp", rows=2048, width=1024, repetition=1,
                qualification=dict(while_open=cut(size=2049), after_late=cut(1), after_delete=cut(1, 0, 1, 2049),
                                   reset=cut(), injected_extra=cut(extra=1)),
                run=dict(rate=250, seconds=10, offered=2500, completed=2497, completed_in_window=2400,
                         source_errors=2, second_write_errors=1, probe_source_errors=1,
                         response_us=stats(2497, 2, 3), service_us=stats(2497), elapsed_us=10000000, achieved_per_second=249.7,
                         cluster_wal_bytes=800, inserts=20, deletes=10, distinct=104,
                         visibility=dict(unresolved=2, observed_us=stats(22),
                                         scheduled_us=stats(22, 3, 4)), settled=cut(1, 2, 3)))


class Report(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def report(self, *cases):
        rows = [dict(docker_cpus=4),
                dict(postgres=dict(wal_level="logical"), payload_storage="external"), *cases]
        path = self.root / "sample.ndjson"
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
        return report.comparison(path, ("Timestamp",), (250,), 1)["250"]["Timestamp"]

    def test_unsuccessful_requests_and_unobserved_probes_remain_in_results(self):
        r = self.report(trial())
        self.assertEqual(r["probes"], [dict(offered=25, failed=1, observed=22, unresolved=2)])
        self.assertEqual(r["requests"][0]["completed"], 2497)
        self.assertEqual(r["settled"][0]["wrong"], 2)
        self.assertEqual(r["scheduled_us"]["p95"][1], 4)

    def test_missing_or_duplicated_trials(self):
        with self.assertRaisesRegex(ValueError, "missing trials"):
            self.report()
        with self.assertRaisesRegex(ValueError, "duplicate trial"):
            self.report(trial(), trial())

    def test_omitted_probes_or_corrupt_control(self):
        for key in ("scheduled_us", "observed_us"):
            cell = trial()
            cell["run"]["visibility"][key]["samples"] -= 1
            with self.assertRaisesRegex(ValueError, "sample count"):
                self.report(cell)
        cell = trial()
        cell["qualification"]["injected_extra"] = cut()
        with self.assertRaisesRegex(ValueError, "extra record"):
            self.report(cell)

    def test_reverse_order_is_checked_even_with_complete_data(self):
        source = Path("benchmarks/observations/stress.ndjson")
        report.stress(source)
        with self.assertRaisesRegex(ValueError, "trial order"):
            report.stress(source, reverse=True)
        header, pg, *runs = report.records(source)
        reversed_file = self.root / "reverse.ndjson"
        reversed_file.write_text("".join(json.dumps(r) + "\n" for r in [header, pg, *reversed(runs)]))
        report.stress(reversed_file, reverse=True)

    def test_native_controls_need_their_own_marker(self):
        def native(size=2050):
            return dict(cut(size=size), native_boundary=dict(reached=True, wait_us=900, missed_5s=False))

        run = trial()["run"]
        run["settled"] = native()
        phases = ("while_open", "after_late", "after_delete", "reset")
        for missing in phases:
            controls = {name: native(2049 if name in ("while_open", "after_delete") else 2050)
                        for name in phases}
            controls["injected_extra"] = cut(extra=1)
            report.cuts("Logical", run, controls, 2048)
            controls[missing]["native_boundary"]["reached"] = False
            with self.assertRaisesRegex(ValueError, "unconfirmed"):
                report.cuts("Logical", run, controls, 2048)
            del controls[missing]["native_boundary"]
            with self.assertRaisesRegex(ValueError, "missing native"):
                report.cuts("Logical", run, controls, 2048)

    def test_marker_overrun_is_independent_of_eventual_confirmation(self):
        b = dict(wait_us=5_000_001, reached=True, missed_5s=False)
        with self.assertRaisesRegex(ValueError, "invalid marker wait"):
            report.marker(dict(native_boundary=b), control=False)
        b.update(missed_5s=True)
        self.assertTrue(report.marker(dict(native_boundary=b), control=False)["reached"])
        b.update(reached=False, wait_us=60_000_000)
        self.assertFalse(report.marker(dict(native_boundary=b), control=False)["reached"])
        with self.assertRaisesRegex(ValueError, "unconfirmed"):
            report.marker(dict(native_boundary=b), control=True)

    def test_truncated_gzip_trace(self):
        path = self.root / "writers.gz"
        with gzip.open(path, "wt") as stream:
            stream.write("70 70 10\n")
        with self.assertRaisesRegex(ValueError, "incomplete"):
            report.trace_check(path, dict(commits=2), False)

    def test_backlog_belongs_to_the_scheduled_interval(self):
        rows = [(990000, 90000, 50000), (1001000, 1000, 0), (3000000, 2400000, 2399000)]
        self.assertEqual(report.scheduled_intervals(rows), [
            dict(second=0, arrivals=2, p95_response_us=2400000,
                 p95_lag_us=2399000, p95_service_us=40000),
            dict(second=1, arrivals=1, p95_response_us=1000,
                 p95_lag_us=0, p95_service_us=1000)])

    def test_three_readers_need_each_final_cut(self):
        directory = Path("benchmarks/observations")
        source = directory / "three.ndjson"
        cells = report.records(source)
        cells[-1]["wrong"]["orders_two"] = 1
        altered = self.root / "nonconverged.ndjson"
        altered.write_text("".join(json.dumps(r) + "\n" for r in cells))
        with self.assertRaisesRegex(ValueError, "reader cut"):
            report.three(altered, directory / "three-latencies.xz")

    def rewrite(self, filename, edit):
        records = report.records(Path("benchmarks/observations") / filename)
        edit(records)
        target = self.root / filename
        target.write_text("".join(json.dumps(r) + "\n" for r in records))
        return target

    def test_size_and_throughput_are_derived_from_workload(self):
        cell = trial()
        cell["qualification"]["reset"] = cut(size=0)
        with self.assertRaisesRegex(ValueError, "source size"):
            self.report(cell)
        cell = trial()
        cell["run"].update(source_errors=0, probe_source_errors=0, second_write_errors=3)
        cell["run"]["visibility"]["unresolved"] = 3
        with self.assertRaisesRegex(ValueError, "settled: incorrect source size"):
            self.report(cell)
        cell = trial()
        cell["run"]["achieved_per_second"] += 1
        with self.assertRaisesRegex(ValueError, "achieved rate"):
            self.report(cell)

    def test_rotated_block_cannot_be_reordered(self):
        def swap(rows):
            rows[22], rows[23] = rows[23], rows[22]

        with self.assertRaisesRegex(ValueError, "trial order"):
            report.comparison(self.rewrite("comparison.ndjson", swap))

    def test_marker_work_includes_prior_cleanup(self):
        for cut_name in ("prior", "resolved"):
            for key in ("index_entries", "index_scans", "logical_seeks", "retired"):
                def zero(rows):
                    rows[2][cut_name]["consume"][key] = 0

                with self.subTest(cut=cut_name, key=key), self.assertRaisesRegex(ValueError, "marker"):
                    report.markers(self.rewrite("marker-sweep.ndjson", zero))

    def test_matching_lag_deltas_cannot_hide_missing_work(self):
        def omit(rows):
            for row in rows:
                if row.get("phase") == "update":
                    row["routes"]["r1"].update(attempts=0, attempted_items=0, published=0)

        with self.assertRaisesRegex(ValueError, "lag ordinary"):
            report.lag(self.rewrite("lag.ndjson", omit))

    def test_calibration_and_first_page_bound(self):
        def broken(rows):
            rows[0]["calibration"][2]["written_bytes"] = 0

        def late(rows):
            rows[2]["first_page_ns"] = rows[2]["elapsed_ns"] + 1

        with self.assertRaisesRegex(ValueError, "calibration"):
            report.footprint(self.rewrite("footprint.ndjson", broken))
        with self.assertRaisesRegex(ValueError, "coverage"):
            report.footprint(self.rewrite("footprint.ndjson", late))

    def test_lag_counter_recomputed(self):
        source = Path("benchmarks/observations/lag.ndjson")
        cells = report.records(source)
        self.assertEqual(set(report.lag(source)), {"inventory", "mirror", "bounded"})
        cells[-1]["r5_published"] += 1
        altered = self.root / "edited.ndjson"
        altered.write_text("".join(json.dumps(r) + "\n" for r in cells))
        with self.assertRaisesRegex(ValueError, "lag delta"):
            report.lag(altered)

    def test_footprint_accepts_image_storage_label(self):
        def to_image(rows):
            for row in rows[1:]:
                if row.get("storage") == "mirror":
                    row["storage"] = "image"

        self.assertIn("trials", report.footprint(self.rewrite("footprint.ndjson", to_image)))

        def mix_labels(rows):
            for row in rows[1:]:
                if row.get("storage") == "mirror":
                    row["storage"] = "image"
                    break

        with self.assertRaisesRegex(ValueError, "missing write measurement"):
            report.footprint(self.rewrite("footprint.ndjson", mix_labels))

    def test_lag_accepts_image_and_scoped_repeat_recovery(self):
        def to_image_scoped(rows):
            for row in rows[1:]:
                if row.get("storage") == "mirror":
                    row["storage"] = "image"
                if row.get("arm") == "lag" and row.get("phase") == "repeat":
                    if row.get("storage") in ("inventory", "image"):
                        row["recovery_scans"] = 1
                        row["source_calls"] = 13
                        row["projected_bytes"] = row["projected_bytes"] // 2 + 1024
                    elif row.get("storage") == "bounded":
                        row["recovery_scans"] = 1
                        row["source_calls"] = 18
                        row["projected_bytes"] = row["projected_bytes"] * 2 // 3
            # Recompute lag_minus_control deltas for all three blocks.
            for base in (1, 8, 15):
                block = rows[base:base + 7]
                ctrl = block[:3]
                lag_rows = block[3:6]
                delta = block[6]
                for key in ("source_calls", "projected_bytes"):
                    delta[key] = sum(r[key] for r in lag_rows[1:]) - sum(r[key] for r in ctrl[1:])

        result = report.lag(self.rewrite("lag.ndjson", to_image_scoped))
        self.assertEqual(set(result), {"inventory", "image", "bounded"})

        def to_image_keys_scoped(rows):
            to_image_scoped(rows)
            for row in rows[1:]:
                if (row.get("arm") == "lag" and row.get("phase") == "repeat"
                        and row.get("storage") in ("inventory", "image")):
                    row["source_calls"] = 12
            for base in (1, 8, 15):
                block = rows[base:base + 7]
                ctrl = block[:3]
                lag_rows = block[3:6]
                block[6]["source_calls"] = (
                    sum(r["source_calls"] for r in lag_rows[1:])
                    - sum(r["source_calls"] for r in ctrl[1:])
                )

        keys_result = report.lag(self.rewrite("lag.ndjson", to_image_keys_scoped))
        self.assertEqual(keys_result["image"]["difference"]["source_calls"], 3)

        for field, value, msg in [
            ("source_calls", 11, "lag scoped read accounting"),
            ("source_calls", 18, "lag scoped read accounting"),
            ("recovery_scans", 0, "lag scoped read accounting"),
            ("projected_bytes", 138808, "lag scoped read accounting"),
        ]:
            def bad_scoped(rows, field=field, value=value):
                to_image_scoped(rows)
                for row in rows[1:]:
                    if (row.get("storage") == "image"
                            and row.get("arm") == "lag" and row.get("phase") == "repeat"):
                        row[field] = value

            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, msg):
                report.lag(self.rewrite("lag.ndjson", bad_scoped))

        def bad_legacy_mirror(rows):
            for row in rows[1:]:
                if (row.get("storage") == "mirror"
                        and row.get("arm") == "lag" and row.get("phase") == "repeat"):
                    row["recovery_scans"] = 0

        with self.assertRaisesRegex(ValueError, "lag read accounting"):
            report.lag(self.rewrite("lag.ndjson", bad_legacy_mirror))

    def test_overlapping_repair_requires_consistent_runtime_and_durable_counters(self):
        source = Path("benchmarks/observations/overlap.ndjson")
        rows = report.records(source)
        self.assertEqual(report.overlap(rows)[1]["forced_calls"], 52)
        for i, field, value in [(1, "published", 4097), (4, "attempted", 0),
                                (5, "runtime_calls", 0), (-1, "uncertain", False)]:
            with self.subTest(stage=i, field=field):
                changed = [row.copy() for row in rows]
                changed[i][field] = value
                with self.assertRaises(ValueError):
                    report.overlap(changed)

    def test_overlapping_repair_format3_accepts_scoped_recovery_and_rejects_full_table(self):
        events = report.records(Path("benchmarks/observations/overlap-format3.ndjson"))
        result = report.overlap(events, format3=True)
        self.assertEqual([r["published"] for r in result], [4096, 2, 0, 1, 0, 3, 1, 1])
        self.assertEqual([r["forced_calls"] for r in result], [0, 1, 0, 0, 1, 2, 1, 1])
        with self.assertRaisesRegex(ValueError, "wrong repair cost at overlap"):
            bad = [row.copy() for row in events]
            bad[1]["published"] = 4096 + 1 + 3 * 4096
            report.overlap(bad, format3=True)
        with self.assertRaisesRegex(ValueError, "wrong repair cost at ordinary"):
            bad = [row.copy() for row in events]
            bad[3]["published"] += 1
            report.overlap(bad, format3=True)
        with self.assertRaisesRegex(ValueError, "wrong repair cost at unchanged"):
            bad = [row.copy() for row in events]
            bad[-1]["published"] += 4096
            report.overlap(bad, format3=True)
        with self.assertRaisesRegex(ValueError, "forced_read_calls delta disagrees"):
            bad = [row.copy() for row in events]
            bad[1]["forced_read_calls"] += 1
            bad[1]["point_lookup_calls"] += 1
            report.overlap(bad, format3=True)

    def test_overlap_matched_validates_exact_category_accounting(self):
        events = report.records(Path("benchmarks/observations/overlap-matched.ndjson"))
        result = report.overlap_matched(events)
        self.assertEqual(
            [(r["stage"], r["published"], r["forced_pages"], r["point_lookup_calls"])
             for r in result["stages"]],
            [
                ("overlap_1", 2, 0, 1),
                ("overlap_3", 4, 0, 1),
                ("sparse_keys", 2, 0, 1),
                ("cap_below", 255, 0, 1),
                ("cap_at", 256, 0, 1),
                ("cap_above", 4096, 16, 0),
            ],
        )
        for idx, field, value, msg in [
            (1, "forced_pages", 1, "forced_read_calls mismatch"),
            (2, "meter_calls", 99, "meter_calls mismatch"),
            (2, "active_during_injections", 0, "active recovery during injections"),
            (3, "published", 3, "unexpected matched overlap cost"),
            (6, "forced_pages", 15, "forced_read_calls mismatch"),
        ]:
            with self.subTest(idx=idx, field=field):
                bad = [row.copy() for row in events]
                bad[idx][field] = value
                with self.assertRaisesRegex(ValueError, msg):
                    report.overlap_matched(bad)


if __name__ == "__main__":
    unittest.main()
