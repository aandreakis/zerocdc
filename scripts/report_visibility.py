"""Verify the visibility experiment independently of reported timing rankings."""
from bisect import bisect_left
from datetime import datetime
import json
from pathlib import Path
import re

if __package__:
    from . import visibility
    from .report import cuts, distribution, paired_times, records, require, verify_rate
else:
    import visibility
    from report import cuts, distribution, paired_times, records, require, verify_rate


def rank(data, percent):
    return sorted(data)[(percent * len(data) - 1) // 100] if data else None


def timing(run):
    timing = run["study"]["cadence"]
    starts = timing["starts_us"]
    gap = timing["start_gap_us"]
    passes = run["relay"]["passes"]
    require(len(starts) == passes and starts and starts[0] >= 0, "invalid pass count")
    require(starts[-1] >= run["elapsed_us"] and
            timing["span_us"] - starts[-1] - timing["drain_us"] in (0, 1),
            "missing quiet pass")
    gaps = [b-a for a, b in zip(starts, starts[1:])]
    require(all(g >= max(1, run["study"]["interval_ms"] * 1000) for g in gaps),
            "passes released early")
    for summary in (timing["pass_us"], gap):
        distribution(summary, passes-1)
    for key, p in (("p50", 50), ("p95", 95), ("p99", 99), ("max", 100)):
        require(not gaps or rank(gaps, p) - gap[key] in (0, 1), "pass clock mismatch")
    probes = run["visibility"]
    trace = probes["trace_us"]
    lags = [lag for _, lag in trace]
    observed = probes["observed_us"]
    require(len(lags) == observed["samples"] and all(lag >= 0 for lag in lags),
            "incomplete probe trace")
    for key, p in (("p50", 50), ("p95", 95), ("p99", 99), ("max", 100)):
        require(rank(lags, p) == observed[key], "probe timing mismatch")
    # Partition the delay at the first start at or after the recorded acknowledgement.
    # A reader that already saw the insert contributes only to the first component.
    before, after, phase = [], [], []
    for commit, lag in trace:
        require(0 <= commit <= run["elapsed_us"], "probe outside load clock")
        i = bisect_left(starts, commit)
        phase.append(starts[i] - commit)
        residual = min(lag, phase[-1])
        before.append(residual)
        after.append(lag - residual)
    return dict(pass_p50_us=timing["pass_us"]["p50"], pass_p95_us=timing["pass_us"]["p95"],
                gap_p50_us=gap["p50"], probes=len(trace), observed_p50_us=observed["p50"],
                observed_p95_us=observed["p95"],
                mean_before_us=round(sum(before)/len(before)) if before else None,
                mean_after_us=round(sum(after)/len(after)) if after else None,
                next_start_p95_us=rank(phase, 95), observed_by_next_start=after.count(0))


def violations(run, resources, rows, width):
    reasons = []
    offered = run["offered"]
    if run["completed"] != offered:
        reasons.append("errors")
    if run["completed_in_window"] * 1000 < 999 * offered:
        reasons.append("completion")
    for p, cutoff in (("p95", 5000), ("p99", 15000)):
        value = run["response_us"][p]
        if value is None or value > cutoff:
            reasons.append(p)
    if run["visibility"]["unresolved"] or not run["settled"]["exact"]:
        reasons.append("visibility")
    interval = run["study"]["interval_ms"]
    if interval:
        ms = run["seconds"] * 1000 + interval
        require(ms % interval == 0, "partial budget slot")
        slots = ms // interval
        upper = rows + 2 + (offered+100)//101
        if run["relay"]["passes"] > slots:
            reasons.append("starts")
        if resources["charged_bytes"] * 10 > 11 * upper * (width + 8) * slots:
            reasons.append("projection")
        if resources["source_statements"] * 1000 > 750 * ms:
            reasons.append("statements")
        if resources["source_buffer_accesses"] * 1000 > 150000 * ms:
            reasons.append("buffers")
        c = run["study"]["resources"]
        if 100000 * c["observer_ticks"] > 15 * ms * c["ticks_per_second"]:
            reasons.append("cpu")
    return reasons


def account(run, mode, width, clocks):
    res = run["study"]["resources"]
    require(res["ticks_per_second"] > 0 and res["observer_ticks"] >= 0
            and res["client_cpu_ns"] > 0, "invalid CPU clock")
    state = run["relay"]
    sql = res["sql"]
    index = {(s["side"], s["kind"]): s for s in sql}
    require(len(sql) == len(index) and all(s["side"] in ("source", "target")
            and s["calls"] > 0 and all(type(s[k]) is int and s[k] >= 0 for k in
            ("calls", "plans", "returned", "plan_us", "exec_us", "reads", "hits")) for s in sql),
            "invalid SQL counters")

    def source(key, *kinds):
        return sum(s[key] for (side, kind), s in index.items()
                   if side == "source" and (not kinds or kind in kinds))

    def target(key, *kinds):
        return sum(s[key] for (side, kind), s in index.items()
                   if side == "target" and (not kinds or kind in kinds))

    src = source("calls")
    if mode == "Snapshot":
        require(src == source("calls", "snapshot") == state["passes"] and
                source("returned") == state["returned"], "missing snapshot read")
    else:
        n = state["logical_reads"]
        require(source("calls", "page", "lookup", "upper") == n and
                source("calls", "upper") == source("returned", "upper") == state["passes"] and
                source("calls", "page") >= state["passes"] and
                source("calls", "pin") == source("calls", "catalog") == source("calls", "primary") == n
                and src == n * 6 and source("calls", "other") == n * 2, "missing observer statements")
    require(state["sent"] == target("returned", "upsert", "delete"), "inconsistent publication counts")
    times = res["clocks"]
    require((times is not None) == clocks, "unexpected clock build")
    if clocks:
        require(set(times) == {"POSTGRES_CATALOG", "POSTGRES_PIN", "POSTGRES_FINISH", "INVENTORY",
                "TRANSACTION", "COMMIT", "METER_ENCODE", "METER_WAIT", "SOURCE", "DELIVERY", "IMAGE",
                "IDLE_WAIT"} and all((v["n"] > 0 and v["ns"] >= 0) or v["n"] == v["ns"] == 0
                for v in times.values()), "invalid wall clocks")
        calls = source("calls", "catalog") + target("calls", "catalog")
        require(times["POSTGRES_CATALOG"]["n"] == times["POSTGRES_PIN"]["n"] ==
                times["POSTGRES_FINISH"]["n"] == calls and times["SOURCE"]["n"] ==
                times["METER_WAIT"]["n"] == state.get("logical_reads", 0) and
                times["TRANSACTION"]["n"] == times["COMMIT"]["n"], "inconsistent wall clocks")
    charged = (width + 8)*source("returned", "page", "lookup", "snapshot") + 8*source("returned", "upper")
    return dict(charged_bytes=charged, source_statements=src,
                source_buffer_accesses=source("hits")+source("reads"),
                source_cpu_us=round(1e6*res["observer_ticks"]/res["ticks_per_second"]),
                process_cpu_us=round(res["client_cpu_ns"]/1000),
                source_plan_us=source("plan_us"), source_exec_us=source("exec_us"),
                catalog_plan_us=source("plan_us", "catalog")+target("plan_us", "catalog"),
                target_statements=target("calls"), published=state["sent"])


def window(run, mode, rows, width, controls, clocks, delta=0):
    require(run["rate"] == 1000 and
            run["offered"] == run["seconds"] * run["rate"] == run["completed"] +
            run["source_errors"] + run["second_write_errors"] and run["second_write_errors"] >= 0
            and 0 <= run["completed_in_window"] <= run["completed"], "invalid admission count")
    paired_times(run["service_us"], run["response_us"], run["completed"])
    verify_rate(run)
    cuts(mode, run, controls, rows, delta)
    return account(run, mode, width, clocks)


def drain_check(run):
    # Both timestamps are truncated independently to whole microseconds.
    starts = run["study"]["cadence"]["starts_us"]
    cut = starts[-1]
    before, prefix = [], []
    end = run["seconds"] * 1_000_000 - run["study"]["interval_ms"] * 1000
    ambiguous = 0
    trace = run["visibility"]["trace_us"]
    for ack, lag in trace:
        elapsed = ack + lag
        if elapsed <= cut - 2:
            before.append(lag)
        elif elapsed <= cut:
            ambiguous += 1
        if ack < end:
            prefix.append(lag)
    return dict(drain=len(trace) - len(before) - ambiguous, boundary=ambiguous,
                before_drain_p95_us=rank(before, 95), prefix=len(prefix),
                prefix_p95_us=rank(prefix, 95))


def prelude(cell, rows, width, pairs):
    run = cell["run"]
    warm = run["warmup"]
    rep = cell["repetition"]
    mode = cell["mode"]
    require(warm["seconds"] == visibility.PRELUDE[rows] and warm["completed"] == warm["offered"]
            and warm["visibility"]["unresolved"] == 0 and warm["settled"]["exact"]
            and warm["relay"]["passes"] >= 3, "incomplete loaded warmup")
    for record, offset in ((warm, 0), (run, warm["offered"])):
        cfg = record["study"]
        require(cfg["offset"] == offset and cfg["stream"] == rep and cfg["probe_phase"] == rep % 4 * 25
                and all(cfg[k] == run["study"][k] for k in
                        ("inside", "interval_ms", "page_rows", "meter_mb")), "unmatched warmup stream")
    window(warm, mode, rows, width, cell["qualification"], False)
    timing(warm)
    # Disjoint lane ownership fixes the write mix independently of the database scheduler.
    key = (rows, run["study"]["inside"], rep)
    shape = tuple(r[k] for r in (warm, run) for k in ("inserts", "deletes", "distinct"))
    if not run["source_errors"]:
        require(pairs.setdefault(key, shape) == shape, "unpaired input stream")
    return warm["inserts"] - warm["deletes"]


def provenance_header(docker, setup, recovery):
    def matches(pattern, value):
        return isinstance(value, str) and re.fullmatch(pattern, value)

    def count(value):
        return type(value) is int and value > 0

    require(set(setup) == {"revision", "dirty", "environment", "binary_sha256", "inputs",
                           "phase", "planning", "payload_storage", "postgres"}
            and matches(r"[0-9a-f]{40}", setup["revision"]),
            "missing or unexpected provenance fields")
    require(not recovery or setup["dirty"] is False, "dirty recovery measurement")
    require(set(docker) == {"docker_cpus", "docker_memory_bytes", "docker_arch", "docker_version"}
            and count(docker["docker_cpus"]) and count(docker["docker_memory_bytes"])
            and matches(r"[A-Za-z0-9_]+", docker["docker_arch"])
            and matches(r"[0-9]+\.[0-9]+\.[0-9]+[A-Za-z0-9.+-]*", docker["docker_version"]),
            "invalid Docker provenance")
    pg = setup["postgres"]
    require(isinstance(pg, dict) and set(pg) == {"server_version", "block_size", "shared_buffers",
            "wal_level", "fsync", "synchronous_commit", "default_transaction_isolation"}
            and matches(r"[0-9]+\.[0-9]+(?: \([A-Za-z0-9 .+-]+\))?", pg["server_version"])
            and all(matches(r"[1-9][0-9]*", pg[k]) for k in ("shared_buffers", "block_size")),
            "invalid PostgreSQL provenance")
    host = setup["environment"]
    tools = {"rustc", "cargo", "python", "compose"}
    require(isinstance(host, dict) and set(host) == tools | {"system", "release", "arch", "cpus", "memory_bytes"}
            and host["system"] in ("Darwin", "Linux") and matches(r"[A-Za-z0-9_]+", host["arch"])
            and matches(r"[0-9]+\.[0-9]+(?:\.[0-9]+)?", host["release"])
            and count(host["cpus"]) and count(host["memory_bytes"])
            and all(matches(r"[0-9]+\.[0-9]+\.[0-9]+", host[k]) for k in tools),
            "invalid host or tool provenance")
    # Validate historical input identities without assuming a later checkout has identical files.
    files = setup["inputs"]
    required = set(visibility.INPUTS) | {"crates/zerocdc/src/lib.rs", "crates/zerocdc/src/store.rs",
                                        "crates/zerocdc/src/observe.rs", "crates/zerocdc/src/runtime.rs",
                                        "crates/zerocdc-bench/src/bin/compare.rs"}
    required.update(f"crates/zerocdc-bench/src/bin/compare/{module}.rs"
                    for module in ("relay", "study", "workload"))
    require(isinstance(files, dict) and required <= files.keys()
            and all(matches(r"crates/zerocdc(?:-bench)?/src/(?:\w+/)*\w+\.rs", name)
                    for name in files.keys() - required - {"examples/managed.yaml"})
            and all(matches(r"[a-f0-9]{64}", h) for h in [setup["binary_sha256"], *files.values()]),
            "invalid build or input hashes")


def provenance_trial(docker, setup, cell, expected, previous):
    p = cell.get("provenance")
    require(isinstance(p, dict) and set(p) == {"revision", "dirty", "source_sha256", "binary_sha256",
                                              "argv", "started_utc", "finished_utc", "duration_us"}
            and p["revision"] == setup["revision"] and p["dirty"] is setup["dirty"]
            and p["binary_sha256"] == setup["binary_sha256"]
            and p["source_sha256"] == visibility.digest(setup["inputs"])
            and p["argv"] == visibility.arguments(setup["phase"], expected),
            "missing or inconsistent trial provenance")
    times = []
    for key in ("started_utc", "finished_utc"):
        value = p[key]
        require(isinstance(value, str) and value.endswith("+00:00"), "expected UTC trial timestamp")
        stamp = datetime.fromisoformat(value)
        require(stamp.isoformat(timespec="microseconds") == value, "invalid trial timestamp")
        times.append(stamp)
    start, finish = times
    duration = p["duration_us"]
    run = cell["run"]
    spans = sum(r["study"]["cadence"]["span_us"] for r in (run["warmup"], run))
    # Bound wall-clock slew separately from the monotonic clocks used for the experiment.
    require((previous is None or previous <= start) and finish > start
            and type(duration) is int and duration >= spans > 0
            and abs((finish - start).total_seconds() * 1e6 - duration) < 100_000,
            "invalid or overlapping trial times")
    data = {k: v for k, v in cell.items() if k != "trial_sha256"}
    require(cell.get("trial_sha256") == visibility.digest([docker, setup, data]),
            "trial checksum mismatch")
    return finish


def validate(path, group):
    # The repeat has the original warm schedule. Its evidence must include provenance.
    recovery = group == "recovery"
    if recovery:
        def unique(pairs):
            obj = dict(pairs)
            require(len(obj) == len(pairs), "duplicate field in recovery evidence")
            return obj
        docker, setup, *cells = [json.loads(line, object_pairs_hook=unique)
                                 for line in Path(path).read_text().splitlines()]
        group = "warm"
    else:
        docker, setup, *cells = records(path)
    require(all(isinstance(r, dict) for r in (docker, setup, *cells)), "expected JSON record")
    attest = recovery or any("environment" in r or "inputs" in r or "binary_sha256" in r
                             or "provenance" in r or "trial_sha256" in r for r in (setup, *cells))
    if attest:
        require(group in ("warm", "warm-smoke"), "unexpected trial provenance")
        provenance_header(docker, setup, recovery)
    previous = None
    server = setup["postgres"]
    require(setup["phase"] == group and setup["planning"] == "on" and docker["docker_cpus"] > 0
            and re.fullmatch("[0-9a-f]{40}", setup["revision"]) and type(setup["dirty"]) is bool and
            setup["payload_storage"] == "external" and server["wal_level"] == "logical" and
            server["default_transaction_isolation"] == "read committed" and
            server["fsync"] == server["synchronous_commit"] == "on", "invalid fixture settings")
    output = []
    pairs = {}
    for cell, expected in zip(cells, visibility.schedule(group), strict=True):
        r = cell["run"]
        study = r["study"]
        mode, rows, width = cell["mode"], cell["rows"], cell["width"]
        key = (rows, width, r["seconds"], study["interval_ms"], study["inside"],
               cell["repetition"], (mode, study["page_rows"], study["meter_mb"]))
        require(key == expected, "visibility trial order or settings")
        warmed = group in ("warm", "warm-smoke")
        require(("warmup" in r) == warmed, "unexpected warmup configuration")
        if not warmed:
            require(not any(study.get(k, 0) for k in ("offset", "stream", "probe_phase")),
                    "unexpected stream")
        delta = prelude(cell, rows, width, pairs) if warmed else 0
        usage = window(r, mode, rows, width, cell["qualification"], group in ("profile", "smoke"), delta)
        extras = {}
        if attest:
            previous = provenance_trial(docker, setup, cell, expected, previous)
            extras["trial_sha256"] = cell["trial_sha256"]
        if recovery:
            extras["service_p99_us"] = r["service_us"]["p99"]
            extras["service_max_us"] = r["service_us"]["max"]
        if warmed:
            extras["observer_buffer_reads"] = sum(t["reads"] for t in study["resources"]["sql"]
                                                  if t["side"] == "source")
            extras["warm_passes"] = r["warmup"]["relay"]["passes"] - 1
            if study["interval_ms"]:
                extras["sensitivity"] = drain_check(r)
        output.append(dict(rows=rows, mode=mode, rep=cell["repetition"], inside=study["inside"],
                           page=study["page_rows"], meter_mb=study["meter_mb"],
                           interval=study["interval_ms"], passes=r["relay"]["passes"],
                           late=r["offered"]-r["completed_in_window"], p95_us=r["response_us"]["p95"],
                           p99_us=r["response_us"]["p99"], unresolved=r["visibility"]["unresolved"],
                           exact=r["settled"]["exact"], violations=violations(r, usage, rows, width),
                           **timing(r), **usage, **extras))
    return {"setup": setup, "trials": output}
