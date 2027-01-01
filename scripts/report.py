"""Validate settled cuts, controls and coverage before aggregating recorded trials."""
import argparse
import collections
import gzip
import hashlib
import itertools
import json
import lzma
from pathlib import Path
from statistics import median

if __package__:
    from . import native, recovery_note
else:
    import native
    import recovery_note

MODES = ("Bare", "Timestamp", "Snapshot", "Sync", "Async", "SqlBroker", "Outbox",
         "XidSnapshot", "Logical", "Zerocdc")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def records(path):
    lines = Path(path).read_text().splitlines()
    require(lines, f"empty evidence file {path}")
    return [json.loads(line) for line in lines]


def distribution(times, size):
    values = [times[p] for p in ("p50", "p95", "p99", "max")]
    require(times["samples"] == size and size >= 0, "wrong sample count")
    if not size:
        require(values == [None] * 4, "empty distribution has values")
    else:
        require(all(type(n) is int and n >= 0 for n in values)
                and values == sorted(values), "invalid percentile order")


def paired_times(earlier, later, size):
    for times in (earlier, later):
        distribution(times, size)
    if size:
        require(all(earlier[p] <= later[p] for p in ("p50", "p95", "p99", "max")),
                "impossible latency order")


def marker(cut, control):
    boundary = cut.get("native_boundary")
    require(isinstance(boundary, dict), "missing native marker")
    waited = boundary.get("wait_us")
    reached = boundary.get("reached")
    require(type(waited) is int and waited >= 0 and type(reached) is bool
            and boundary.get("missed_5s") is (waited > 5_000_000), "invalid marker wait")
    require(reached if control else reached or waited >= 60_000_000, "unconfirmed native marker")
    return boundary


def cuts(mode, run, control, rows, initial_delta=0):
    if mode == "Bare":
        require(control is None and run["settled"] is None and run["visibility"] is None,
                "unexpected bare delivery")
        return
    expected = dict(while_open=rows+1, after_late=rows+2, after_delete=rows+1,
                    reset=rows+2, injected_extra=rows+2)
    expected["settled"] = None if run["source_errors"] else rows + 2 + initial_delta + run["inserts"] - run["deletes"]
    for name, size in expected.items():
        cut = run[name] if name == "settled" else control[name]
        counts = tuple(cut[k] for k in ("missing", "wrong", "extra"))
        require(all(type(n) is int and n >= 0 for n in counts), "negative discrepancy")
        require(cut["exact"] is (counts == (0, 0, 0)), f"{name}: contradictory equality")
        require(cut["source_rows"] - counts[0] + counts[2] == cut["target_rows"]
                and counts[0] + counts[1] <= cut["source_rows"], f"{name}: membership count")
        require(size is None or cut["source_rows"] == size, f"{name}: incorrect source size")
        if mode == "Logical" and name != "injected_extra":
            marker(cut, control=name != "settled")
        if name == "settled":
            continue  # A timed outcome belongs in the report, including a failed cut.
        if name == "injected_extra":
            require(counts == (0, 0, 1), "extra record not detected")
        elif mode == "Timestamp" and name in ("after_late", "after_delete"):
            require(counts == (1, 0, int(name == "after_delete")), "invalid late-commit control")
        else:
            require(cut["exact"], f"{mode}: {name} failed with {counts}")
    probes = run["visibility"]
    require(0 <= run["probe_source_errors"] <= run["source_errors"] and probes["unresolved"] >= 0,
            "impossible probe losses")
    phase = run.get("study", {}).get("probe_phase", 0)
    require(0 <= phase < 101, "invalid probe phase")
    found = (run["offered"] + 100 - phase) // 101 - run["probe_source_errors"] - probes["unresolved"]
    paired_times(probes["observed_us"], probes["scheduled_us"], found)


def verify_rate(run):
    # Rust uses the full elapsed time for the rate and truncates the clock to microseconds.
    elapsed, seconds = run["elapsed_us"], run["seconds"]
    require(type(elapsed) is int and elapsed > 0 and seconds > 0, "invalid load clock")
    upper = run["completed"] / max(seconds, elapsed / 1e6)
    lower = run["completed"] / max(seconds, (elapsed + 1) / 1e6)
    require(lower - 1e-9 <= run["achieved_per_second"] <= upper + 1e-9, "invalid achieved rate")


def comparison(path, modes=MODES, rates=(250, 1000), repeats=3, rows=2048, width=1024,
               seconds=10, reverse=False):
    docker, postgres, *cells = records(path)
    require(docker["docker_cpus"] > 0 and postgres["postgres"]["wal_level"] == "logical"
            and postgres["payload_storage"] == "external", "missing cluster settings")
    order = [(modes[(offset + rep) % len(modes)], rate, rep + 1)
             for rep in range(repeats) for rate in rates for offset in range(len(modes))]
    if reverse:
        order.reverse()
    expected = set(order)
    groups = collections.defaultdict(list)
    for cell in cells:
        mode = cell["mode"]
        r = cell["run"]
        key = (mode, r["rate"], cell["repetition"])
        require(key in expected, f"unexpected or duplicate trial {key}")
        expected.remove(key)
        require((cell["rows"], cell["width"], r["seconds"]) == (rows, width, seconds),
                f"workload mismatch {key}")
        require(r["source_errors"] >= 0 and r["second_write_errors"] >= 0
                and r["completed"] + r["source_errors"] + r["second_write_errors"]
                == r["offered"] == seconds * r["rate"], f"incomplete {key}")
        require(0 <= r["completed_in_window"] <= r["completed"], f"invalid completion count {key}")
        paired_times(r["service_us"], r["response_us"], r["completed"])
        verify_rate(r)
        cuts(mode, r, cell["qualification"], rows)
        groups[key[:2]].append((key[2], r))
    require(not expected, f"missing trials {sorted(expected)}")
    require([(c["mode"], c["run"]["rate"], c["repetition"]) for c in cells] == order,
            "unexpected load trial order")
    table = {}
    for rate in rates:
        cohorts = [r for mode in modes for _, r in groups[(mode, rate)] if not r["source_errors"]]
        require(len({(r["inserts"], r["deletes"], r["distinct"]) for r in cohorts}) <= 1,
                "mismatched logical inputs")
        for mode in modes:
            trials = [r for _, r in sorted(groups[(mode, rate)])]

            def stats(get):
                series = [get(trial) for trial in trials]
                if None in series:
                    return None
                return [min(series), median(series), max(series)]

            record = {
                "application_us": {p: stats(lambda r: r["response_us"][p])
                                   for p in ("p50", "p95", "p99")},
                "in_window": stats(lambda r: r["completed_in_window"]),
                "throughput": stats(lambda r: r["achieved_per_second"]),
                "cluster_wal_bytes": stats(lambda r: r["cluster_wal_bytes"]),
                "requests": [{k: r[k] for k in ("offered", "completed", "source_errors",
                                                 "second_write_errors")} for r in trials],
            }
            if mode != "Bare":
                for out, clock in (("visible_us", "observed_us"), ("scheduled_us", "scheduled_us")):
                    record[out] = {p: stats(lambda r: r["visibility"][clock][p])
                                   for p in ("p50", "p95", "p99")}
                record["probes"] = [
                    dict(offered=(r["offered"] + 100) // 101, failed=r["probe_source_errors"],
                         observed=r["visibility"]["observed_us"]["samples"],
                         unresolved=r["visibility"]["unresolved"]) for r in trials]
                record["settled"] = [r["settled"] for r in trials]
                if mode == "Logical":
                    checks = [r["settled"]["native_boundary"] for r in trials]
                    record["verified_cuts"] = [b["reached"] and r["settled"]["exact"]
                                               for b, r in zip(checks, trials)]
                record["mismatches"] = {
                    field: stats(lambda r: r["settled"][field])
                    for field in ("missing", "wrong", "extra")}
            if mode == "Zerocdc":
                record["hub"] = {k: stats(lambda r: r["relay"][k])
                                 for k in ("logical_reads", "passes", "sent",
                                           "serialized_bytes", "store_bytes")}
            table.setdefault(str(rate), {})[mode] = record
    return table


def fanout(root):
    phases = ["separate_bootstrap"] * 2 + ["shared_bootstrap", "unchanged", "one_change",
                                           "silent_overwrite", "forced_key", "forced_all"]
    samples = [records(root / f"paced-fanout-{i}.ndjson") for i in range(1, 4)]
    for sample in samples:
        require([r["phase"] for r in sample] == phases, "missing fan-out phase")
    result = []
    for i, group in enumerate(zip(*samples)):
        first = group[0]
        phase = phases[i]
        items = (256, 256, 256, 0, 1, 0, 1, 256)[i]
        routes = ("orders", "report")
        wanted = routes[i:i + 1] if i < 2 else routes
        for row in group:
            require(row["published_items"] == dict.fromkeys(wanted, items), f"count {phase}")
            require(row["source_calls"] == (5, 5, 5, 5, 5, 5, 7, 15)[i], f"calls {phase}")
            oracle = "one_expected_mismatch" if i == 5 else "exact_with_preserve"
            require(row["oracle"] == oracle, f"oracle {phase}")
            require(row["rows"] == 256 and row["page_rows"] == 64, f"shape {phase}")
            require(row["projected_bytes"] == first["projected_bytes"], f"input {phase}")
        result.append(dict(phase=phase, median_us=median(r["elapsed_us"] for r in group),
                           bytes=first["projected_bytes"], calls=first["source_calls"],
                           items=first["published_items"]))
    return result


def scale(path, original=False, rows=250000):
    setup, seed, changed, repair = records(path)
    require((setup["n"], setup["width"], setup["page"], setup["bytes_per_second"])
            == (rows, 20000, 128, 32000000), "scale input")
    require([r["phase"] for r in (seed, changed, repair)] == [
        "bootstrap", "two_changes_and_one_silent_edit", "follow_with_point_repair"], "scale phases")
    for row, wrong in zip((seed, changed, repair), (0, 1, 0)):
        require(row["target_rows"] == setup["n"] and row["mismatches"] == wrong, "scale oracle")
    if not original:
        require(changed["silent_key"] == 2, "unexpected interference")
    require(seed["published_items_total"] >= setup["n"]
            and all(r["projected_bytes"] >= setup["n"] * setup["width"]
                    for r in (seed, changed, repair)), "incomplete wide traversal")
    require(repair["published_items_total"] == changed["published_items_total"] + 1
            == seed["published_items_total"] + 3, "wrong scale delivery count")
    return {"payload": setup["n"] * setup["width"], "seed": seed, "ordinary": changed,
            "repair": repair, "physical_source_bytes": setup["source_relation_bytes"],
            "bootstrap_excess": seed["published_items_total"] - setup["n"],
            "follow_extra_call": repair["source_calls"] - changed["source_calls"]}


def cost(path):
    header, *runs = records(path)
    require((header["phase"], header["rows"], header["page"], header["pass_budget_ms"])
            == ("setup", 512, 64, 500), "cost study shape")
    phases = ("bootstrap", "reference", "calls", "bytes")
    require([(r["width"], r["phase"]) for r in runs]
            == list(itertools.product((64, 4096), phases)), "missing observer trial")
    for r in runs:
        bootstrap = r["phase"] == "bootstrap"
        expected = None if bootstrap else r["run_ms"] > header["pass_budget_ms"]
        require(r["run_over_budget"] is expected and r["exact"], "invalid pass budget or cut")
        require(r["published_items"] == (512 if bootstrap else 2), "cost publication count")
        require(r["logical_calls"] == r["observer"]["range_calls"] == 9
                and r["observer"]["range_rows"] == 513, "cost acquisition count")
        require(r["observer"]["calls"] > 9 and r["projected_bytes"] >= r["width"] * 512,
                "incomplete observer counters")
        require(r["calls_per_s"] == (8 if r["phase"] == "calls" else 1000)
                and r["bytes_per_s"] == (1000000 if r["phase"] == "bytes" else 100000000),
                "wrong observer budget")
    return {"trials": runs, "misses": [[r["width"], r["phase"]] for r in runs if r["run_over_budget"]],
            "sql_commands": [r["observer"]["calls"] for r in runs],
            "lock_wait_messages": sum(r["lock_wait_messages"] for r in runs)}


def footprint(path):
    setup, *runs = records(path)
    require((setup["phase"], setup["rows"], setup["width"]) == ("setup", 4096, 256)
            and setup["os"] in ("darwin", "linux"), "local accounting setup")
    calibration = setup["calibration"]
    require([r["payload"] for r in calibration] == [0, 1 << 20, 4 << 20] and all(
        abs(r["written_bytes"] - r["payload"]) <= 65536 for r in calibration), "write calibration")
    third = "image" if any(t["storage"] == "image" for t in runs) else "mirror"
    cells = itertools.product((64, 512), ("inventory", third, "bounded"),
                              ("bootstrap", "unchanged", "endpoints"))
    require([(t["page"], t["storage"], t["phase"]) for t in runs] == list(cells),
            "missing write measurement")
    field = "logical_writes" if setup["os"] == "darwin" else "cancelled_write_bytes"
    require(all(r[field] >= 0 and r["written_bytes"] >= 0 for r in calibration + runs),
            "invalid process accounting")
    result = []
    for t in runs:
        init = t["phase"] == "bootstrap"
        changes = 2 if t["phase"] == "endpoints" else 0
        require(t["wrong"] == [0, 0] and t["published"] == (
            4096 if init or t["storage"] == "bounded" else changes), "local study cut")
        require(t["calls"] == t["pages"] + 1 == 1 + 4096 // t["page"]
                and t["projected_bytes"] >= 4096 * 256 and t["store_bytes"] > 0,
                "local study traversal")
        elapsed = t["elapsed_ns"]
        first = t["first_page_ns"]
        require(elapsed > 0 and ((init and first is None) or (
            not init and type(first) is int and 0 < first < elapsed)), "invalid coverage clock")
        interval = None if init else [elapsed-first, elapsed]
        result.append({**t, "oldest_observation_age_ns": interval})
    return dict(setup=setup, trials=result)


def scheduled_intervals(rows):
    """Group by scheduled arrival, keeping queueing in its original interval."""
    windows = collections.defaultdict(list)
    for end, response, lag in rows:
        windows[(end - response) // 1_000_000].append((response, lag, response - lag))
    result = []
    for second, observations in sorted(windows.items()):
        rank = (95 * len(observations) - 1) // 100
        response, lag, service = (sorted(column)[rank] for column in zip(*observations))
        result.append({"second": second, "arrivals": len(observations),
                       "p95_response_us": response, "p95_lag_us": lag, "p95_service_us": service})
    return result


def trace_check(trace, active, original):
    reader = lzma.open if Path(trace).suffix == ".xz" else gzip.open
    with reader(trace, "rt", encoding="ascii") as stream:
        rows = [tuple(map(int, line.split())) for line in stream]
    require(len(rows) == active["commits"] > 0, "incomplete response trace")
    if original:
        require(all(len(r) == 1 and r[0] >= 0 for r in rows) and rows == sorted(rows),
                "invalid original trace")
        series = {"response_us": [r[0] for r in rows]}
    else:
        require(all(len(r) == 3 for r in rows)
                and all(t >= response >= lag >= 0 for t, response, lag in rows)
                and rows == sorted(rows) and min(t-r for t, r, _ in rows) == 0
                and active["span_us"] == rows[-1][0], "invalid writer clocks")
        series = {"response_us": [r for _, r, _ in rows],
                  "schedule_lag_us": [lag for _, _, lag in rows],
                  "service_us": [r-lag for _, r, lag in rows]}
    for name, samples in series.items():
        samples.sort()
        for p in (50, 95, 99):
            require(samples[(len(samples) * p - 1) // 100] == active[name][f"p{p}"],
                    f"mixed percentile {name}")
    return [] if original else scheduled_intervals(rows)


def mixed(path, trace, small=False, baseline=False, original=False):
    header, seed, active, final = records(path)
    require([r["phase"] for r in (header, seed, active, final)]
            == ["setup", "bootstrap", "writer_only" if baseline else "overlap", "settled"],
            "mixed phases")
    shape = (8192, 3) if small else (2621440, 120)
    require((header["rows"], header["seconds"]) == shape
            and (header["offered_rate"], header["width"]) == (1000, 1920), "mixed workload")
    require(seed["wrong"] == seed["distinct_updates"] == seed["source_commits"] == 0
            and seed["published_total"] >= header["rows"], "dirty start")
    require(active["source_commits"] == active["commits"] == final["source_commits"] > 0
            and active["failures"] == final["wrong"] == 0, "mixed final cut")
    require(0 < active["distinct_updates"] == final["distinct_updates"] <= active["commits"]
            and 0 <= active["wrong"] <= active["distinct_updates"], "impossible mixed outcome")
    if baseline:
        require("published_total" not in active and active["wrong"] == active["distinct_updates"],
                "unexpected writer-only delivery")
    elif not original:
        total = header["rows"] // 512
        require(0 < active["pages_before_launch"] <= active["pages_after_writer"] <= total,
                "wrong page clocks")
        if not small:
            require(active["pages_before_launch"] < active["pages_after_writer"] < total,
                    "writer interval did not finish within the scan")
    before = seed["published_total"]
    middle = before if baseline else active["published_total"]
    delivered = final["published_total"] - middle
    require(middle >= before + active["distinct_updates"] - active["wrong"]
            and delivered >= active["wrong"], "mixed publication accounting")
    intervals = trace_check(trace, active, original)
    return {"by_scheduled_arrival": intervals,
            "payload": header["width"] * header["rows"], "commits": active["commits"],
            "bootstrap": seed, "activity": active, "final": final,
            "different_after_activity": active["wrong"], "final_pass_published": delivered,
            "post_seed_excess_publications": final["published_total"] - before - active["distinct_updates"]}


def three(path, trace, small=False):
    allocation, header, initial, active, quiet = records(path)
    keys = {"catalog", "orders_two", "orders_three"}
    require([r["phase"] for r in (allocation, header, initial, active, quiet)]
            == ["allocation", "setup", "bootstrap", "overlap", "settled"], "fan-out phases")
    rows, seconds = (65536, 3) if small else (2621440, 120)
    require(len(allocation["tables"]) == len(keys) and set(allocation["tables"]) == keys
            and allocation["free_bytes"] >= max(7_000_000_000, 7 * rows * 1920)
            and (header["rows"], header["seconds"], header["width"], header["offered_rate"])
            == (rows, seconds, 1920, 1000), "fan-out setup")
    for cut in (initial, active, quiet):
        require(set(cut["wrong"]) == set(cut["published"]) == keys
                and cut["elapsed_ms"] > 0 and cut["projected_bytes"] >= rows * 1920
                and cut["logical_calls"] >= 1 + rows // 512 and cut["ending_store_bytes"] > 0
                and cut["min_sampled_free_bytes"] >= 5_000_000_000,
                "incomplete reader fan-out")
    distinct = active["distinct_updates"]
    require(initial["distinct_updates"] == initial["source_commits"] == active["failures"] == 0
            and active["commits"] == active["source_commits"] == quiet["source_commits"]
            and 0 < quiet["distinct_updates"] == distinct <= active["commits"]
            and 0 < active["pages_before_launch"] < active["pages_after_writer"] < rows // 512,
            "writer activity outside scan")
    for name in keys:
        wrong = active["wrong"][name]
        start, mid, end = (cut["published"][name] for cut in (initial, active, quiet))
        require(initial["wrong"][name] == quiet["wrong"][name] == 0 and 0 <= wrong <= distinct
                and start >= rows and mid - start >= distinct - wrong and end - mid >= wrong,
                "inconsistent publications or reader cut")
    return dict(bootstrap=initial, overlap=active, settled=quiet,
                by_scheduled_arrival=trace_check(trace, active, False))


def lag(path):
    header, *rows = records(path)
    require(header["phase"] == "setup" and len(rows) == 21 and header["rows"] == 128
            and header["changed"] == 96 and header["width"] == 512
            and header["hub"]["page_rows"] == 16 and header["hub"]["pending_pages"] == 3,
            "lag fixture")
    routes = ("r1", "r2", "r3", "r4", "r5")
    queued = [["r5", int(i == 0), list(range(i*16 + 1, i*16 + 17))] for i in range(3)]
    results = {}
    third = rows[14]["storage"] if len(rows) > 14 else "mirror"
    require(third in ("mirror", "image"), "lag storage label")
    for i, storage in enumerate(("inventory", "bounded", third)):
        block = rows[7*i:7*i+7]
        require(all(row["storage"] == storage for row in block), "lag storage order")
        totals = {}
        for j, arm in enumerate(("control", "lag")):
            sample = block[3*j:3*j+3]
            total = collections.Counter()
            for cell, phase in zip(sample, ("bootstrap", "update", "repeat")):
                held = arm == "lag" and phase == "update"
                require(cell["phase"] == phase and cell["arm"] == arm
                        and set(cell["routes"]) == set(routes), "lag route or phase")
                require(cell["queued"] == (queued if held else [])
                        and bool(cell["blocked_pid"]) == bool(cell["holder_pid"]) == held,
                        "lag evidence of blockage")
                boot_bytes = sample[0]["projected_bytes"]
                scans = cell["recovery_scans"] + 1
                is_repeat_lag = arm == "lag" and phase == "repeat"
                if is_repeat_lag and storage in ("inventory", "image") and third == "image":
                    require(scans == 2
                            and cell["source_calls"] in (12, 13)
                            and boot_bytes < cell["projected_bytes"] < boot_bytes * 2,
                            "lag scoped read accounting")
                else:
                    require(scans >= 1 and (scans > 1) == is_repeat_lag
                            and cell["source_calls"] == 9 * scans
                            and cell["projected_bytes"] == boot_bytes * scans,
                            "lag read accounting")
                if phase != "bootstrap":
                    for key in ("source_calls", "projected_bytes"):
                        total[key] += cell[key]
                for route, status in cell["routes"].items():
                    blocked = held and route == "r5"
                    require(status["mismatches"] == (96 if blocked else 0)
                            and status["pending_pages"] == (3 if blocked else 0)
                            and status["recovery_pending"] == bool(status["error"]) == blocked,
                            "lag cut")
                    require(status["attempted_items"] == status["published"] + 16 * int(blocked)
                            and (not blocked or not status["published"]), "lag attempts")
                    require(0 <= status["attempts"] <= status["attempted_items"] <= 16 * status["attempts"],
                            "lag batch size")
                    if arm == "lag" and phase == "repeat" and route == "r5":
                        require(status["published"] >= 96, "missing catch-up work")
                    elif not blocked:
                        ordinary = 128 if phase == "bootstrap" or storage == "bounded" else (
                            96 if phase == "update" else 0)
                        require(status["published"] == ordinary, "lag ordinary publications")
                    if phase != "bootstrap":
                        for key in ("attempts", "attempted_items", "published"):
                            total[f"{route}_{key}"] += status[key]
            totals[arm] = dict(total)
        delta = {k: totals["lag"][k] - v for k, v in totals["control"].items()}
        require(block[-1] == dict(phase="lag_minus_control", storage=storage, **delta),
                "incorrect lag delta")
        results[storage] = {**totals, "difference": delta,
                            "peak_bytes": max(r["sampled_peak_bytes"] for r in block[:-1])}
    return results


def markers(path):
    docker, pg, *cells = records(path)
    require(docker["docker_cpus"] > 0 and pg["postgres"]["track_counts"] == "on",
            "marker environment")
    expected = {(w, o, g) for w in (16, 256, 4096) for o in (1, 4) for g in (0, w // 2)}
    summary = []
    for cell in cells:
        key = cell["W"], cell["overlap"], cell["rolled_back_before"]
        require(key in expected, "unexpected marker cell")
        expected.remove(key)
        before = key[0] - key[1] - key[2]
        require(cell["visible_before"] == before and cell["newly_visible"] == 1
                and cell["rolled_back_at_cut"] == key[1] - 1 and cell["exact"], "marker cuts")
        for name, count in (("prior", before), ("resolved", before + 1)):
            arms = cell[name]
            require(set(arms) == {"rescan", "identity", "consume"}, "marker arms")
            for mode, arm in arms.items():
                work = count if name == "prior" or mode == "rescan" else 1
                require(arm["business_keys"] == work and arm["marker_rows"] == work,
                        "incorrect marker resolution")
                require(arm["index_entries"] >= work and arm["index_scans"] > 0
                        and arm["logical_seeks"] > 0, "marker work counters")
                require(arm["retired"] == (work if mode == "consume" else 0), "marker retirement")
                require(arm["retained_rows"] == (0 if mode == "consume" else count),
                        "marker backlog")
            require(arms["consume"]["inbox_rows"] == count, "missing transfer")
        summary.append({"cell": list(key), "index_entries": {
            k: v["index_entries"] for k, v in cell["resolved"].items()}})
    require(not expected, "missing marker cells")
    return summary


def hints(path):
    header, *trials = records(path)
    require((header["phase"], header["rows"], header["interval_ms"], header["page"]) ==
            ("setup", 512, 5000, 64), "hint configuration")
    arms = ("none", "absent", "partial", "all")
    require([(t["distinct"], t["arm"]) for t in trials] ==
            list(itertools.product((4, 32), arms)), "hint trial coverage")
    table = []
    for t in trials:
        n = t["distinct"]
        offered = dict(none=0, absent=n, partial=n//2, all=n)[t["arm"]]
        wrong = t["early_wrong"]
        require(t["updates"] == 64 and t["offered"] == offered
                and 0 <= t["early_lookups"] <= t["total_lookups"] <= t["submitted"] <= offered
                and 0 < t["early_ms"] < t["final_ms"] and t["final_wrong"] == 0
                and t["published"] == n, "hint delivery")
        require(wrong == sorted(set(wrong)) and all(512-n < k <= 512 for k in wrong)
                and n - len(wrong) <= t["early_lookups"], "hint cut")
        if t["arm"] == "absent":
            require(t["submitted"] == 0, "unexpected receiver")
        table.append({**t, "early_wrong": len(wrong)})
    return table


def initial_stress(root):
    prelude, pg, *completed = records(root / "stress-initial.ndjson")
    journal = (root / "stress-initial.txt").read_text().splitlines()
    require(prelude["docker_cpus"] > 0 and pg["payload_storage"] == "external",
            "missing initial stress settings")
    require([(r["mode"], r["run"]["rate"]) for r in completed] ==
            [(m, r) for r in (1000, 5000) for m in ("Bare", "Snapshot", "Logical", "Zerocdc")][:6],
            "incomplete failure prelude")
    require(journal[-2:] == ["compare Logical 5000/s repetition 1",
                             'Error: "native subscription did not publish the validation boundary"'],
            "missing original boundary failure")
    return {"completed": len(completed), "stopped_at": journal[-2], "error": journal[-1]}


def overlap(events, format3=False):
    """Separate ordinary calls from repair work across one runtime restart."""
    stages = ["seed", "overlap", "quiet", "ordinary", "interrupted", "restarted",
              "unchanged", "unchanged"]
    require([row["stage"] for row in events] == stages, "wrong repair sequence")
    rows, calls = 4096, 1 + 4096 // 256
    work = [(rows, 0), (1 + 3 * rows, 1 + 3 * calls), (0, 0), (3, 0), (0, 1),
            (1 + 2 * rows, 2 * calls), (rows, calls), (rows, calls)]
    follow = published = runtime = forced_durable = 0
    results = []
    for i, (event, expected) in enumerate(zip(events, work, strict=True)):
        require(all(type(event[k]) is int and event[k] >= 0
                    for k in ("published", "follow_calls", "runtime_calls", "attempted")),
                "invalid repair counter")
        require(event["uncertain"] is (i >= 5) and event["attempted"] == int(i == 4),
                "lost attempted send or shared uncertainty")
        ordinary = event["follow_calls"] - follow
        total = event["runtime_calls"] - (0 if i == 5 else runtime)
        delta = event["published"] - published, total - ordinary
        require(ordinary >= 0, f"wrong repair cost at {stages[i]}")
        if format3:
            require(all(type(event[k]) is int and event[k] >= 0
                        for k in ("ordinary_endpoints", "ordinary_pages",
                                  "forced_endpoints", "forced_pages",
                                  "point_lookup_calls", "forced_read_calls")),
                    "invalid format-3 repair breakdown")
            require(event["follow_calls"] == event["ordinary_endpoints"] + event["ordinary_pages"],
                    "follow_calls disagrees with ordinary breakdown")
            require(event["forced_read_calls"] == (
                        event["forced_endpoints"] + event["forced_pages"] + event["point_lookup_calls"]
                    ),
                    "forced_read_calls disagrees with forced breakdown")
            forced_delta = event["forced_read_calls"] - forced_durable
            require(forced_delta == delta[1],
                    f"forced_read_calls delta disagrees with runtime_calls at {stages[i]}")
            pub, forced = delta
            if i == 0:
                valid = delta == (rows, 0)
            elif i == 1:
                valid = 1 <= pub < 1 + 3 * rows and 1 <= forced < 1 + 3 * calls
            elif i == 2:
                valid = delta == (0, 0)
            elif i == 3:
                valid = delta == (1, 0)
            elif i == 4:
                valid = pub == 0 and 1 <= forced < calls
            elif i == 5:
                valid = 0 <= pub < 1 + 2 * rows and 0 <= forced < 2 * calls
            else:
                valid = 0 <= pub < rows and 0 <= forced < calls
            require(valid, f"wrong repair cost at {stages[i]}")
            forced_durable = event["forced_read_calls"]
        else:
            require(delta == expected, f"wrong repair cost at {stages[i]}")
        if i == 0 or i >= 6:
            require(ordinary == calls, "incomplete ordinary pass")
        results.append(dict(stage=stages[i], published=delta[0], forced_calls=delta[1]))
        follow, published, runtime = event["follow_calls"], event["published"], event["runtime_calls"]
    return results


def overlap_matched(events):
    require(len(events) == 7, "expected setup plus 6 matched overlap and cap-boundary stages")
    setup, *rows_out = events
    require(setup.get("phase") == "setup"
            and setup.get("rows") == 4096
            and setup.get("page_rows") == 256
            and setup.get("revisit_cap") == 256
            and type(setup.get("dirty")) is bool
            and isinstance(setup.get("revision"), str),
            "invalid matched overlap setup")
    pages_per_pass = setup["rows"] // setup["page_rows"]
    expected = {
        "overlap_1": (2, 0, 1, 1),
        "overlap_3": (4, 0, 1, 1),
        "sparse_keys": (2, 0, 1, 1),
        "cap_below": (255, 0, 1, 1),
        "cap_at": (256, 0, 1, 1),
        "cap_above": (4096, pages_per_pass, 0, pages_per_pass + 1),
    }
    stage_order = (
        "overlap_1", "overlap_3", "sparse_keys", "cap_below", "cap_at", "cap_above",
    )
    counters = (
        "published", "ordinary_endpoints", "ordinary_pages", "read_calls",
        "forced_endpoints", "forced_pages", "point_lookup_calls",
        "forced_read_calls", "meter_calls",
    )
    results = []
    for event, stage in zip(rows_out, stage_order, strict=True):
        require(event.get("stage") == stage, f"unexpected matched overlap stage {event.get('stage')}")
        require(all(type(event[k]) is int and event[k] >= 0 for k in counters),
                f"invalid matched overlap counter at {stage}")
        require(event["read_calls"] == event["ordinary_endpoints"] + event["ordinary_pages"],
                f"read_calls mismatch at {stage}")
        require(event["forced_read_calls"] == (
                    event["forced_endpoints"] + event["forced_pages"] + event["point_lookup_calls"]
                ),
                f"forced_read_calls mismatch at {stage}")
        require(event["meter_calls"] == event["read_calls"] + event["forced_read_calls"],
                f"meter_calls mismatch at {stage}")
        require(event["ordinary_pages"] == event["ordinary_endpoints"] * pages_per_pass,
                f"incomplete ordinary pass at {stage}")
        if stage == "overlap_3":
            require(type(event.get("active_during_injections")) is int
                    and event["active_during_injections"] >= 1,
                    "overlap_3 must confirm active recovery during injections")
        exp_pub, exp_pages, exp_lookups, exp_forced = expected[stage]
        require(event["published"] == exp_pub
                and event["forced_pages"] == exp_pages
                and event["point_lookup_calls"] == exp_lookups
                and event["forced_read_calls"] == exp_forced,
                f"unexpected matched overlap cost at {stage}")
        results.append(dict(event))
    return dict(setup=dict(setup), stages=results)


def stress(path, reverse=False):
    modes = ("Bare", "Snapshot", "Logical", "Zerocdc")
    rates = (1000, 5000)
    return comparison(path, modes, rates, repeats=1, rows=16384, width=2048, seconds=30,
                      reverse=reverse)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", type=Path, default=Path("benchmarks/observations"))
    p.add_argument("--check", action="store_true")
    p.add_argument("--comparison-only", action="store_true")
    a = p.parse_args()
    report = {"comparison": comparison(a.root / "comparison.ndjson")}
    if a.comparison_only:
        print(json.dumps(report, indent=2))
        return
    report["fanout"] = fanout(a.root)
    report["scale"] = scale(a.root / "scale-merged.ndjson")
    report["doubled"] = scale(a.root / "scale-doubled.ndjson", rows=500000)
    archived = a.root.resolve() == Path("benchmarks/observations").resolve()
    if archived:
        report["original"] = scale(a.root / "scale-original.ndjson", original=True)
        report["paced"] = scale(a.root / "scale-paced.ndjson")
    report["stress"] = stress(a.root / "stress.ndjson")
    report["stress_reverse"] = stress(a.root / "stress-reverse.ndjson", reverse=True)
    report["cost"] = cost(a.root / "cost.ndjson")
    report["footprint"] = footprint(a.root / "footprint.ndjson")
    trace_format = "xz" if archived else "gz"
    traces = []
    for arm in ("mixed", "baseline"):
        trace = f"{arm}-latencies.{trace_format}"
        traces.append(trace)
        report[arm] = mixed(a.root / f"{arm}.ndjson", a.root / trace, baseline=arm == "baseline")
    trace = f"three-latencies.{trace_format}"
    traces.append(trace)
    report["three"] = three(a.root / "three.ndjson", a.root / trace)
    report["lag"] = lag(a.root / "lag.ndjson")
    report["native"] = native.validate(records(a.root / "native.ndjson"))
    report["hints"] = hints(a.root / "hints.ndjson")
    report["markers"] = markers(a.root / "marker-sweep.ndjson")
    stems = ["comparison", "stress", "stress-reverse", "scale-merged", "scale-doubled", "cost",
             "footprint", "mixed", "baseline",
             "lag", "marker-sweep", "hints", "native", "three", *(f"paced-fanout-{i}" for i in range(1, 4))]
    if archived:
        for label in ("initial", "revised"):
            prefix = f"three-{label}"
            trace = f"{prefix}-latencies.gz"
            report[prefix] = three(a.root / f"{prefix}.ndjson", a.root / trace, small=True)
            stems.append(prefix)
            traces.append(trace)
        report["mixed_original"] = mixed(a.root / "mixed-original.ndjson",
                                         a.root / "mixed-original-latencies.gz", original=True)
        stems += ["scale-original", "scale-paced", "mixed-original"]
        for arm in ("mixed", "baseline"):
            prefix = f"{arm}-first"
            report[prefix] = mixed(a.root / f"{prefix}.ndjson",
                                   a.root / f"{prefix}-latencies.gz", baseline=arm == "baseline")
            stems.append(prefix)
            traces.append(f"{prefix}-latencies.gz")
        stems.append("stress-initial")
        report["initial_stress"] = initial_stress(a.root)
        traces.extend(("mixed-original-latencies.gz", "stress-initial.txt"))
    if __package__:
        from . import report_visibility
    else:
        import report_visibility
    for group in ("profile", "paired", "spaced", "relaxed", "warm"):
        stem = f"visibility-{group}"
        report[stem] = report_visibility.validate(a.root / f"{stem}.ndjson", group)
        stems.append(stem)
    if archived:
        report["overlap"] = overlap(records(a.root / "overlap.ndjson"))
        stems.append("overlap")
        report["lag-dispatch"] = lag(a.root / "lag-dispatch.ndjson")
        report["visibility-dispatch"] = report_visibility.validate(
            a.root / "visibility-dispatch.ndjson", "spaced")
        report["visibility-recovery"] = report_visibility.validate(
            a.root / "visibility-recovery.ndjson", "recovery")
        stems.extend(["lag-dispatch", "visibility-dispatch", "visibility-recovery"])
        report["overlap-format3"] = overlap(records(a.root / "overlap-format3.ndjson"), format3=True)
        report["overlap-matched"] = overlap_matched(records(a.root / "overlap-matched.ndjson"))
        report["lag-format3"] = lag(a.root / "lag-format3.ndjson")
        report["cost-format3"] = cost(a.root / "cost-format3.ndjson")
        report["footprint-format3"] = footprint(a.root / "footprint-format3.ndjson")
        report["hints-format3"] = hints(a.root / "hints-format3.ndjson")
        report["visibility-format3"] = report_visibility.validate(
            a.root / "visibility-format3.ndjson", "recovery")
        stems.extend([
            "overlap-format3", "overlap-matched", "lag-format3", "cost-format3",
            "footprint-format3", "hints-format3", "visibility-format3",
        ])
    files = [f"{stem}.ndjson" for stem in stems] + traces
    report["sha256"] = {name: hashlib.sha256((a.root / name).read_bytes()).hexdigest()
                        for name in sorted(files)}
    outputs = {a.root / "summary.json": json.dumps(report, indent=2) + "\n"}
    if archived:
        outputs[a.root.parent / "recovery.md"] = recovery_note.render(report["visibility-recovery"])
    for path, text in outputs.items():
        if a.check:
            require(path.read_text() == text, f"{path} out of date")
        else:
            path.write_text(text)
    if a.check:
        print("Verified delivery controls, comparative trials, visibility, fan-out, mixed writes, costs and marker sweep")


if __name__ == "__main__":
    main()
