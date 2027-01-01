"""Render the archived warm repeat from the trials validated by report_visibility."""


def pairs(trials):
    # Validation fixes the schedule. Odd and even blocks reverse the running order.
    for first, second in zip(trials[::2], trials[1::2], strict=True):
        snap, hub = sorted((first, second), key=lambda r: r["mode"])
        if (snap["mode"] != "Snapshot" or hub["mode"] != "Zerocdc"
                or any(snap[k] != hub[k] for k in ("rows", "interval", "inside", "rep"))):
            raise ValueError("unpaired recovery trials")
        case = "Small" if not snap["interval"] else "Inside" if snap["inside"] else "Tail"
        yield case, snap, hub


def difference(snap, hub, key):
    if snap["violations"] or hub["violations"]:
        return "excluded"
    a, b = (r if key == "observed_p95_us" else r["sensitivity"] for r in (snap, hub))
    if a[key] is None or b[key] is None:
        return "n/a"
    return f"{(b[key]-a[key])/1000:+.3f}"


def span(values, digits):
    values = list(values)
    if not values:
        return "n/a"
    lo, hi = min(values), max(values)
    return f"{lo:.{digits}f}" if lo == hi else f"{lo:.{digits}f} to {hi:.{digits}f}"


def results(study):
    rows = study["trials"]
    blocks = list(pairs(rows))
    eligible = [(case, a, b) for case, a, b in blocks if not (a["violations"] or b["violations"])]
    yield "# Warmed PostgreSQL visibility repeat"
    yield ('[measured] The [warmed repeat](observations/visibility-recovery.ndjson) used clean revision '
           f'`{study["setup"]["revision"][:7]}` on the [Mac fixture](observations/README.md#machine-and-build). '
           "Both methods run with no source-log access. PostgreSQL keeps its ordinary crash-recovery log. "
           "See also the [companion warmed trials](observations/visibility.md#after-a-loaded-warmup).")
    yield ("[target] Follow the [loaded protocol](visibility.md#loaded-confirmation) at 1,000 offers/s. "
           "Small seeds 2,048 keys plus two controls before a 4-second warmup and a 10-second trial. Each method "
           "pauses 10 ms between passes. The Hub reads up to 256 rows per page at a setting of 100 MB/s. "
           "Tail and Inside seed 16,384 keys plus two controls and run for 18 seconds after a 6-second warmup. "
           "Starts are at least 1.5 seconds apart. The Hub uses 4,096 rows per page at 1,000 MB/s. "
           "Small and Tail insert probes above the initial keys. Inside inserts in gaps between them.")
    yield ("Snapshot reads the entire table in one statement and compares it with the previous image "
           "in memory. The Hub pages through the table and persists its inventory and delivery work in "
           "SQLite. Both start on fresh tables and replay the same workload within a block. Snapshot "
           "runs first in odd blocks and the Hub in even blocks. After warmup, the driver waits for "
           "delivery and verifies equality before resetting the counters and arrival clock. Sessions, "
           "data and comparison state carry over.")
    yield ("[target] Require all offers to succeed, at least 99.9 percent in the window, "
           "foreground p95 at most 5 ms and p99 at most 15 ms, all probes seen and final equality. "
           "Only Tail and Inside share the [source limits](visibility.md#criteria-fixed-before-comparison) "
           "on passes, bytes, CPU, statements and buffer accesses. These cap totals, leaving burst size, "
           "memory, physical I/O and durability unmatched.")
    yield "## Within each block"
    yield ("[measured] Entries show Snapshot / Hub. Passes include the final quiet pass. "
           "Visibility runs from the source acknowledgment of a persistent insert through the first "
           "matching poll response. Foreground response starts at scheduled arrival. Source CPU covers "
           "the PostgreSQL observer backends. Client CPU includes the writers, polling and delivery "
           "through relay completion. Neither clock measures total system CPU.")
    table = ["| Case | Block | Probes seen | Passes | Visibility p95 ms | Source CPU s | Client CPU s | Foreground p99 ms | Missed limits |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---|"]
    for case, snap, hub in blocks:
        values = [case, str(snap["rep"])]
        for key, divisor, fmt in (("probes", 1, ".0f"), ("passes", 1, ".0f"),
                                  ("observed_p95_us", 1000, ".3f"), ("source_cpu_us", 1e6, ".2f"),
                                  ("process_cpu_us", 1e6, ".2f"), ("p99_us", 1000, ".3f")):
            values.append(" / ".join("n/a" if r[key] is None else format(r[key]/divisor, fmt)
                                     for r in (snap, hub)))
        failures = [f"{name} {failure}" for name, r in (("Snapshot", snap), ("Hub", hub))
                    for failure in r["violations"]]
        values.append(", ".join(failures) or "none")
        table.append("| " + " | ".join(values) + " |")
    yield "\n".join(table)
    for case, snap, hub in blocks:
        for name, r in (("Snapshot", snap), ("Hub", hub)):
            if "p99" in r["violations"] and r["service_p99_us"] is not None:
                yield (f'[measured] In {case} block {r["rep"]}, {name} recorded a foreground p99 of '
                       f'{r["p99_us"]/1000:.3f} ms from scheduled arrival and {r["service_p99_us"]/1000:.3f} ms '
                       f'from actual issue. The maximum from issue was {r["service_max_us"]/1000:.3f} ms. '
                       "Different requests can supply these percentiles. The archive keeps foreground "
                       "summaries and individual visibility probes. It cannot identify the cause of the delay.")
    yield (f'[derived] The readers saw {sum(r["probes"] for r in rows):,} probes with '
           f'{sum(r["unresolved"] for r in rows)} unresolved. Final comparisons were exact in '
           f'{sum(r["exact"] for r in rows)} of {len(rows)} timed trials. Summing the observer counters '
           f'gives {sum(r["observer_buffer_reads"] for r in rows):,} shared block reads in '
           f'{sum(r["source_buffer_accesses"] for r in rows):,} hits plus reads. The operating system '
           "cache can satisfy a shared block read.")
    yield "## Paired visibility and the final pass"
    yield (f"[derived] {len(eligible)} of {len(blocks)} pairs qualified. Subtract the Snapshot p95 "
           "from the Hub p95 before rounding, in milliseconds. A negative difference favors the Hub. "
           "A missed limit on either side excludes the pair from every difference. Each percentile "
           "uses the nearest rank within one trial.")
    small = ", ".join(difference(a, b, "observed_p95_us") for case, a, b in blocks if case == "Small")
    ratios = [b["observed_p95_us"]/a["observed_p95_us"] for case, a, b in eligible if case == "Small"]
    yield (f"[derived] In Small the differences in block order were {small} ms. "
           f"The Hub p95 divided by the Snapshot p95 ranged from {span(ratios, 2)}. "
           "With a fixed pause after each pass, the faster full scan gets many more chances to see "
           "an insert. This comparison has no common resource budget.")
    yield ("[derived] The last pass starts after the writers finish. For each paced trial we check "
           "whether the first matching poll response arrived after that start by adding the "
           "acknowledgment offset and observed delay. Dropping those responses selects by outcome. "
           "The prefix instead uses acknowledgments before 16.5 seconds (18 minus 1.5) and keeps "
           "their full delays. Both checks are exploratory. Counts use Snapshot / Hub.")
    table = ["| Case | Block | Full ms | Responses after final start | Before final start only ms | Prefix count | Prefix only ms |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for case, snap, hub in blocks:
        if not snap["interval"]:
            continue
        a, b = (r["sensitivity"] for r in (snap, hub))
        if a["boundary"] or b["boundary"]:
            raise ValueError("ambiguous drain boundary, check timestamp truncation")
        fields = [case, str(snap["rep"]), difference(snap, hub, "observed_p95_us"),
                  f'{a["drain"]} / {b["drain"]}', difference(snap, hub, "before_drain_p95_us"),
                  f'{a["prefix"]} / {b["prefix"]}', difference(snap, hub, "prefix_p95_us")]
        table.append("| " + " | ".join(fields) + " |")
    yield "\n".join(table)
    ranges = [span(((b["observed_p95_us"]-a["observed_p95_us"])/1000
                    for case, a, b in eligible if case == name), 1) for name in ("Tail", "Inside")]
    yield (f"[derived] Among qualifying pairs the full differences ranged from {ranges[0]} ms for Tail "
           f"and {ranges[1]} ms for Inside. The two exploratory columns can agree even when the sets "
           "of probes differ. A late acknowledgment can become visible before the final start.")
    work = []
    for name in ("Snapshot", "Zerocdc"):
        paced = [r for r in rows if r["interval"] and r["mode"] == name]
        mb = span((r["charged_bytes"]/1e6 for r in paced), 1)
        sql = span((r["source_statements"] for r in paced), 0)
        work.append(f"{mb} MB and {sql} source statements")
    faster = [(a, b) for _, a, b in eligible if a["interval"] and b["observed_p95_us"] < a["observed_p95_us"]]
    costlier = sum(all(a[k] < b[k] for k in ("source_cpu_us", "process_cpu_us")) for a, b in faster)
    fraction = "each of them" if costlier == len(faster) else str(costlier)
    yield (f"[derived] Counting projected bytes and SQL over each paced trial gives {work[0]} for "
           f"Snapshot and {work[1]} for the Hub. Each had a source CPU allowance of 0.15 times "
           f"(18 + 1.5), or 2.925 CPU seconds. The Hub had lower visibility p95 in {len(faster)} "
           f"qualifying paced pairs. It used more source and client CPU in {fraction}. "
           "Several probes can share a pass. These short runs cannot establish a general crossover "
           "or predict steady state.")
    yield ("Regenerate this note and [summary](observations/summary.json) with "
           "`python3 -B scripts/report.py`. Add `--check` to compare both with the validated records.")


def render(study):
    return "\n\n".join(results(study)) + "\n"
