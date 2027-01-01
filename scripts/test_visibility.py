"""Corrupt one dimension at a time in a copy of the measurement file."""
import copy
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import recovery_note
import report
import report_visibility as visibility
import visibility as driver


class VisibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = report.records("benchmarks/observations/visibility-paired.ndjson")

    def check(self, records):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "trial.ndjson"
            path.write_text("".join(json.dumps(item) + "\n" for item in records))
            return visibility.validate(path, records[1]["phase"])["trials"]

    def test_missing_or_reordered_cell(self):
        data = copy.deepcopy(self.data)
        with self.assertRaises(ValueError):
            self.check(data[:-1])
        data[2], data[3] = data[3], data[2]
        with self.assertRaisesRegex(ValueError, "order"):
            self.check(data)

    def test_clocks_and_observer_cost(self):
        data = copy.deepcopy(self.data)
        run = data[3]["run"]
        run["study"]["cadence"]["starts_us"].pop()
        with self.assertRaisesRegex(ValueError, "pass count"):
            self.check(data)
        run["study"]["cadence"] = self.data[3]["run"]["study"]["cadence"]
        row = next(s for s in run["study"]["resources"]["sql"]
                   if s["side"] == "source" and s["kind"] == "page")
        row["calls"] += 1
        with self.assertRaisesRegex(ValueError, "observer"):
            self.check(data)
        row["calls"] -= 1
        run["visibility"]["trace_us"].pop()
        with self.assertRaisesRegex(ValueError, "probe trace"):
            self.check(data)

    def test_common_envelopes(self):
        # One second plus one drain interval of 200 ms. Hit each limit exactly.
        run = dict(offered=1000, completed=1000, completed_in_window=999,
                   response_us=dict(p95=5000, p99=15000), visibility=dict(unresolved=0),
                   settled=dict(exact=True), seconds=1, relay=dict(passes=6),
                   study=dict(interval_ms=200, resources=dict(observer_ticks=18, ticks_per_second=100)))
        usage = dict(source_statements=900, source_buffer_accesses=180000,
                     charged_bytes=110 * 20 * 6 * 11 // 10)
        self.assertEqual(visibility.violations(run, usage, 98, 12), [])
        for key in usage:
            usage[key] += 1
        run["study"]["resources"]["observer_ticks"] += 1
        run["response_us"].update(p95=5001, p99=15001)
        run["completed_in_window"] -= 1
        run["visibility"]["unresolved"] += 1
        run["relay"]["passes"] += 1
        self.assertCountEqual(visibility.violations(run, usage, 98, 12),
                             ["starts", "completion", "p95", "p99", "visibility",
                              "projection", "statements", "buffers", "cpu"])

    def test_follow_up_keeps_the_original_criteria(self):
        from visibility import schedule
        cases = list(schedule("spaced"))
        self.assertEqual(len(cases), 18)
        self.assertEqual({c[:4] for c in cases}, {(16384, 2048, 18, 2000)})
        base = list(schedule("paired"))
        self.assertEqual([case[4:] for case in cases],
                         [case[4:] for case in base if case[3] == 1500])

    def test_only_the_hub_meter_changes_in_the_sensitivity_run(self):
        from visibility import schedule
        previous = [case for group in ("paired", "spaced") for case in schedule(group) if case[3]]
        expected = []
        for *work, (mode, page, meter) in previous:
            expected.append((*work, (mode, page, 1000 if mode == "Zerocdc" else meter)))
        self.assertEqual(len(expected), 54)
        self.assertEqual(list(schedule("relaxed")), expected)

    def test_balanced_loaded_repeats(self):
        from visibility import schedule
        runs = list(schedule("warm"))
        self.assertEqual(len(runs), 24)
        for i in range(0, len(runs), 2):
            first, second = runs[i:i+2]
            self.assertEqual(first[:-1], second[:-1])
            self.assertEqual([first[-1][0], second[-1][0]],
                             ["Snapshot", "Zerocdc"] if first[5] % 2 else ["Zerocdc", "Snapshot"])

    def test_reject_mixed_or_unverified_windows(self):
        full = report.records("benchmarks/observations/visibility-warm.ndjson")
        self.assertEqual(len(self.check(full)), 24)
        for key, path, value in [
                ("offset", ["study"], 0),
                ("stream", ["warmup", "study"], 2),
                ("probe_phase", ["study"], 0),
                ("exact", ["warmup", "settled"], False),
                ("completed", ["warmup"], 3999),
                ("source_rows", ["settled"], 0)]:
            data = copy.deepcopy(full)
            record = data[2]["run"]
            for step in path:
                record = record[step]
            record[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.check(data)
        data = copy.deepcopy(full)
        data[2]["run"].pop("warmup")
        with self.assertRaisesRegex(ValueError, "warmup"):
            self.check(data)

    def test_drain_and_early_acknowledgments_do_not_select_the_same_probes(self):
        run = {"seconds": 2, "study": {"cadence": {"starts_us": [0, 1000000, 2000000]},
                                       "interval_ms": 1000},
               "visibility": {"trace_us": [[0, 2000001], [1100000, 100], [1200000, 799999],
                                           [1300000, 700000], [1400000, 599998]]}}
        self.assertEqual(visibility.drain_check(run),
                         dict(drain=1, boundary=2, before_drain_p95_us=599998, prefix=1,
                              prefix_p95_us=2000001))

    def test_retain_failed_foreground_cell(self):
        data = copy.deepcopy(self.data)
        cell = data[8]["run"]
        cell["completed_in_window"] = 0
        cell["study"]["resources"]["observer_ticks"] = 1_000_000
        result = self.check(data)[6]
        self.assertIn("completion", result["violations"])
        self.assertIn("cpu", result["violations"])
        self.assertEqual(len(self.check(data)), 48)


class RecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Exercise the driver with recorded child replies and synthetic clocks in memory only.
        docker, setup, *trials = report.records("benchmarks/observations/visibility-warm.ndjson")
        cluster = {k: setup[k] for k in ("postgres", "payload_storage")}
        outputs = []
        dates = []
        for i, cell in enumerate(trials):
            cell["repetition"] = 1
            outputs.append(json.dumps(cluster) + "\n" + json.dumps(cell))
            start = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=i)
            dates.extend([start, start + timedelta(seconds=40)])
        host = dict(system="Darwin", release="27.2.1", arch="arm64", cpus=12,
                    memory_bytes=96 << 30, python="3.15.3", rustc="1.98.0",
                    cargo="1.98.0", compose="2.40.1")
        sources = driver.inputs()
        cls.data = [docker]
        with (patch("run_revision.provenance", return_value=dict(revision="a"*40, dirty=False)),
              patch("scale.emit", side_effect=lambda **row: cls.data.append(row)),
              patch("scale.sql", return_value="on"), patch("sys.stderr"),
              patch.object(driver, "environment", return_value=(host, docker)),
              patch.object(driver, "inputs", return_value=sources),
              patch.object(driver, "file_hash", return_value="b"*64),
              patch.object(driver, "datetime") as wall, patch.object(driver, "time") as clock,
              patch.object(driver, "subprocess") as process):
            wall.now.side_effect = dates
            clock.monotonic_ns.side_effect = [0, 40_000_000_000] * len(trials)
            process.check_output.side_effect = outputs
            driver.main("warm")

    def check(self, records):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "trial.ndjson"
            path.write_text("".join(json.dumps(item) + "\n" for item in records))
            return visibility.validate(path, "recovery")["trials"]

    def test_recovery_requires_provenance_even_when_earlier_record_was_valid(self):
        legacy = report.records("benchmarks/observations/visibility-warm.ndjson")
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.check(legacy)
        self.assertEqual(len(self.check(self.data)), 24)
        data = copy.deepcopy(self.data)
        del data[4]["provenance"]
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.check(data)

    def test_repeat_note_keeps_missed_limits_and_excludes_all_differences(self):
        study = visibility.validate("benchmarks/observations/visibility-recovery.ndjson", "recovery")
        note = recovery_note.render(study)
        self.assertIn("119.992 / 4.382 | Snapshot p99", note)
        self.assertIn("2.774 ms from actual issue", note)
        self.assertIn("| Tail | 1 | excluded | 14 / 14 | excluded | 164 / 164 | excluded |", note)
        # The order of execution reverses in block two. Keep the sign and paired eligibility.
        self.assertIn("| Inside | 2 | -67.040 | 15 / 13 | -82.424 | 163 / 163 | -82.424 |", note)
        hub = next(t for t in study["trials"] if t["inside"] and t["rep"] == 2 and t["mode"] == "Zerocdc")
        hub["violations"].append("cpu")
        note = recovery_note.render(study)
        self.assertIn("Hub cpu", note)
        self.assertIn("| Inside | 2 | excluded | 15 / 13 | excluded | 163 / 163 | excluded |", note)
        self.assertNotIn("-82.424", note)
        hub["sensitivity"]["boundary"] = 1
        with self.assertRaisesRegex(ValueError, "drain boundary"):
            recovery_note.render(study)

    def test_duplicate_fields_do_not_override_a_checksum_input(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "trial.ndjson"
            path.write_text('{"docker_cpus":4,"docker_cpus":8}\n')
            with self.assertRaisesRegex(ValueError, "duplicate field"):
                visibility.validate(path, "recovery")

    def test_reject_missing_inputs_unsafe_environment_or_dirty_revision(self):
        for field, key, value in [("inputs", "Cargo.lock", "invalid"),
                                  ("inputs", "scripts/compare.sh", None),
                                  ("postgres", "server_version", None),
                                  ("environment", "username", "unexpected"),
                                  ("environment", "rustc", "custom")]:
            data = copy.deepcopy(self.data)
            if value is None:
                del data[1][field][key]
            else:
                data[1][field][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "hashes|host|PostgreSQL"):
                self.check(data)
        data = copy.deepcopy(self.data)
        data[1]["dirty"] = True
        with self.assertRaisesRegex(ValueError, "dirty"):
            self.check(data)

    def test_reject_changed_identity_arguments_or_clock(self):
        for field, value in [("binary_sha256", "f"*64), ("source_sha256", "e"*64),
                             ("revision", "a"*39 + "0"), ("dirty", 0),
                             ("argv", self.data[2]["provenance"]["argv"]),
                             ("started_utc", self.data[2]["provenance"]["started_utc"]),
                             ("finished_utc", "unknown"), ("duration_us", 1)]:
            data = copy.deepcopy(self.data)
            data[3]["provenance"][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "provenance|time"):
                self.check(data)

    def test_checksum_binds_fixture_and_trial_but_keeps_failed_gates(self):
        for index, key in [(0, "docker_cpus"), (2, "trial_sha256")]:
            data = copy.deepcopy(self.data)
            data[index][key] = 1
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "checksum"):
                self.check(data)
        data = copy.deepcopy(self.data)
        cell = data[10]
        cell["run"]["study"]["resources"]["observer_ticks"] = 1_000_000
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.check(data)
        del cell["trial_sha256"]
        cell["trial_sha256"] = driver.digest([data[0], data[1], cell])
        self.assertIn("cpu", self.check(data)[8]["violations"])


if __name__ == "__main__":
    unittest.main()
