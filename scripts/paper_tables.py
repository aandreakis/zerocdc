"""Typeset the comparison tables from validated trial summaries."""
import argparse
import json
from pathlib import Path
from statistics import median


def join(fields):
    return " & ".join(map(str, fields)) + r"\\"


def writers(data):
    cases = [("A, one", "mixed-first"), ("A, off", "baseline-first"),
             ("B, off", "baseline"), ("B, one", "mixed"), ("C, three", "three")]
    for name, key in cases:
        trial = data[key]
        if key == "three":
            active, quiet = trial["overlap"], trial["settled"]
            counts = active["wrong"].values()
            low, high = min(counts), max(counts)
            wrong = f"{low:,}" if low == high else f"{low:,} to {high:,}"
        else:
            active, quiet = trial["activity"], trial["final"]
            wrong = f'{active["wrong"]:,}'
        bins = trial["by_scheduled_arrival"]
        if [v["second"] for v in bins] != list(range(120)):
            raise ValueError("writer table needs all 120 one-second intervals")
        late = sum(v["p95_lag_us"] > 1_000_000 for v in bins)
        yield join([name, f'{active["commits"]:,}', f'{active["distinct_updates"]:,}',
                    f'{active["response_us"]["p95"]/1000:,.1f}',
                    f'{active["service_us"]["p95"]/1000:,.1f}', late, wrong,
                    f'{quiet["elapsed_ms"]/1000:,.1f}'])


def warm_pairs(report, study="visibility-warm"):
    data = report[study]["trials"]
    for i in range(0, len(data), 2):
        snap, hub = sorted(data[i:i+2], key=lambda r: r["mode"])
        keys = ("rows", "inside", "rep", "interval")
        if snap["mode"] != "Snapshot" or hub["mode"] != "Zerocdc" or any(snap[k] != hub[k] for k in keys):
            raise ValueError("unpaired warm trials")
        yield snap, hub


def warm_plot(report):
    # Figure 8 plots the warmed rerun of the paced 16,384-row comparison.
    def x(v):
        if v is None or not 1_500_000 <= v <= 2_000_000:
            raise ValueError("revise warmed plot range")
        return f"{3.56 + (v-1_500_000) / 100_000:.4f}"

    for a, b in warm_pairs(report, "visibility-format3"):
        if a["rows"] != 16_384:
            continue
        y = (1.73 if a["inside"] else 4.13) - (a["rep"] - 1) * .53
        p, q = a["observed_p95_us"], b["observed_p95_us"]
        fields = [f"{y:.2f}", a["rep"], x(p), x(q), f"{p/1000:,.0f}", f"{q/1000:,.0f}",
                  f'{a["source_cpu_us"]/1e6:.2f}', f'{b["source_cpu_us"]/1e6:.2f}',
                  r"\(\ast\)" if a["violations"] or b["violations"] else ""]
        yield r"\drawpair" + "".join("{" + str(k) + "}" for k in fields)


def warm_notes(report):
    yield "## After a loaded warmup"
    yield ""
    yield ("[measured] In the [fresh repeats](visibility-warm.ndjson), each member had a separate "
           "loaded warmup and quiet validation on the same connections. The recorded prelude includes "
           "its own probes, counters and verification. It is excluded from every timed result below. "
           "Both methods processed the same deterministic sequence within a pair. Snapshot ran first "
           "in odd blocks. See [methods](../visibility.md#loaded-confirmation) for the settings. "
           "Repeat has no common source limits. The larger table has 1.5 seconds minimum start spacing. "
           "Visibility starts at source acknowledgment, response at scheduled arrival. Late counts offers "
           "not completed by the end of the window. Pass counts include drain.")
    yield ""
    timed = report["visibility-warm"]["trials"]
    count = sum(t["source_buffer_accesses"] for t in timed)
    reads = sum(t["observer_buffer_reads"] for t in timed)
    yield (f"[derived] Across these timed windows, source observer statements recorded {reads:,} shared "
           f"block reads out of {count:,} hits plus reads. This sums the observer SQL counters. "
           "PostgreSQL can satisfy a shared buffer miss from the operating system cache. These counters "
           "provide no direct evidence of device reads or of the state of SQLite caches.")
    yield ""
    yield "| Placement | Pair | Method | Probes | p95 ms | Response p95 / p99 ms | Late | Passes | Reader CPU s | MB | Failed limits |"
    yield "|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---|"
    for pair in warm_pairs(report):
        for r in pair:
            case = "Repeat" if not r["interval"] else "Inside" if r["inside"] else "Tail"
            failures = ", ".join(r["violations"]) or "none"
            lag = "unseen" if r["observed_p95_us"] is None else f'{r["observed_p95_us"]/1000:.1f}'
            yield (f'| {case} | {r["rep"]} | {r["mode"]} | {r["probes"]} | {lag} | '
                   f'{r["p95_us"]/1000:.2f} / {r["p99_us"]/1000:.2f} | {r["late"]} | {r["passes"]} | '
                   f'{r["source_cpu_us"]/1e6:.2f} | {r["charged_bytes"]/1e6:.1f} | {failures} |')
    yield ""
    yield ("[derived] Pair differences below subtract the Snapshot p95 from the Hub p95 before rounding. "
           "A missed foreground or resource limit on either method excludes that difference. Repeated probes "
           "can share a pass. No independence of observations or significance level is assumed.")
    yield ""
    for name, rows, inside in [("Repeat", 2048, False), ("Tail", 16384, False), ("Inside", 16384, True)]:
        values = ["excluded" if a["violations"] or b["violations"] else
                  f'{(b["observed_p95_us"]-a["observed_p95_us"])/1000:+.1f}'
                  for a, b in warm_pairs(report) if a["rows"] == rows and a["inside"] == inside]
        yield f"- {name} differences in ms were " + ", ".join(values) + "."
    yield ""
    yield "### How the drain affects p95"
    yield ""
    yield ("[derived] In the larger trials the final start includes no new foreground writes. Drain counts "
           "the first matching query responses at or after that start. Compare the sum of acknowledgment "
           "offset and observed delay with the last pass start. The two recorded microsecond durations "
           "are truncated separately. None of the observed sums falls in the two ambiguous boundary bins. "
           "Dropping drain responses selects by the outcome. The alternative prefix uses only acknowledgment "
           "offsets below 16.5 seconds, independently of how long the probe then took. The three paired "
           "differences are Hub minus Snapshot p95 in ms. S and H denote Snapshot and Hub. These are "
           "exploratory calculations. Eligibility still uses the full window.")
    yield ""
    yield "| Position | Pair | Drain (S / H) | Prefix (S / H) | Full | No drain responses | Prefix only |"
    yield "|---|---:|---:|---:|---:|---:|---:|"
    for a, b in warm_pairs(report):
        if not a["interval"]:
            continue
        sa, sb = (r["sensitivity"] for r in (a, b))
        if sa["boundary"] or sb["boundary"]:
            raise ValueError("a probe at the drain boundary requires an interval calculation")
        if a["violations"] or b["violations"]:
            raise ValueError("qualify the drain sensitivity table before comparing trials")
        yield (f'| {"Inside" if a["inside"] else "Tail"} | {a["rep"]} | {sa["drain"]} / {sb["drain"]} | '
               f'{sa["prefix"]} / {sb["prefix"]} | {(b["observed_p95_us"]-a["observed_p95_us"])/1000:+.1f} | '
               f'{(sb["before_drain_p95_us"]-sa["before_drain_p95_us"])/1000:+.1f} | '
               f'{(sb["prefix_p95_us"]-sa["prefix_p95_us"])/1000:+.1f} |')
    yield ""


def visibility_notes(report):
    paired = report["visibility-paired"]["trials"]
    profile = report["visibility-profile"]["trials"]

    def method(r):
        return "Snapshot" if r["mode"] == "Snapshot" else f'Hub {r["page"]:,}'

    def show(value):
        return "n/a" if value is None else f"{value / 1000:,.1f}"

    def values(group, metric):
        items = [r[metric] for r in group]
        return " / ".join(map(show, items))

    yield "# Visibility at the PostgreSQL reader"
    yield ""
    yield ("The Hub needs no source-log access. PostgreSQL keeps its normal crash-recovery log. "
           "See [methods and limits](../visibility.md) before comparing trials. "
           "The [raw comparison](visibility-paired.ndjson) records every probe, pass start and exclusion. "
           "The [diagnostics](visibility-profile.ndjson) use shorter windows with extra clocks.")
    yield ""
    yield from warm_notes(report)
    yield "## Unwarmed runs including the first loaded requests"
    yield ""
    yield ("[measured] These trials began after qualification without a loaded warmup prelude. "
           "See the [dispatch rerun](README.md#dispatch-opportunities) for a companion spaced comparison.")
    yield ""
    yield "## Paired blocks"
    yield ""
    yield ("[measured] Percentiles are within-trial milliseconds, in block order. The Hub byte setting here is 100 MB/s. "
           "Repeat pauses after each completion. Tail and Inside share a fixed minimum time between starts. "
           "Next start measures the interval from source acknowledgement to the next recorded start. "
           "Earlier counts exact poll responses received by that start, over all observed probes. "
           "A pass may have been in progress. Percentiles need not come from the same probe.")
    yield ""
    for rows in (2048, 16384):
        yield f"### {rows:,} initial keys"
        yield ""
        yield "| Schedule | Method | Visibility p50 | Visibility p95 | Next start p95 | Earlier | Missed limits by block |"
        yield "|---|---|---:|---:|---:|---:|---|"
        for name, pace, inside in [("Repeat", False, False), ("Tail", True, False), ("Inside", True, True)]:
            for label in ("Snapshot", "Hub 256", "Hub 4,096"):
                group = [r for r in paired if (r["rows"], bool(r["interval"]), r["inside"], method(r))
                         == (rows, pace, inside, label)]
                misses = [f'{r["rep"]} ({", ".join(r["violations"])})' for r in group if r["violations"]]
                earlier = sum(r["observed_by_next_start"] for r in group)
                probes = sum(r["probes"] for r in group)
                yield (f'| {name} | {label} | {values(group, "observed_p50_us")} | '
                       f'{values(group, "observed_p95_us")} | '
                       f'{values(group, "next_start_p95_us")} | {earlier}/{probes} | {", ".join(misses) or "none"} |')
        yield ""
    yield "## Work and foreground response"
    yield ""
    yield ("[derived] Ranges across all six spaced trials, including any missed limits. "
           "Charge projections in decimal MB. Sum PostgreSQL user and system ticks on the source observer backends. "
           "CPU percentages are relative to one core over the window plus one nominal drain interval. "
           "Statements and buffer accesses include the final pass and use the same denominator. "
           "Response starts at scheduled arrival. Late counts offers absent from the in-window completion total.")
    yield ""
    yield "| Keys | Method | Passes | MB | CPU % | SQL/s | Buffers/s | App p95 ms | App p99 ms | Late |"
    yield "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    for rows, seconds in ((2048, 10), (16384, 18)):
        for label in ("Snapshot", "Hub 256", "Hub 4,096"):
            group = [r for r in paired if (r["rows"], method(r)) == (rows, label) and r["interval"]]
            span = seconds + group[0]["interval"]/1000

            def extent(key, divisor=1, fmt=",.0f"):
                vals = [r[key]/divisor for r in group if r[key] is not None]
                if not vals:
                    return "n/a"
                low, high = (format(f(vals), fmt) for f in (min, max))
                return low if low == high else f"{low} to {high}"

            cells = [f"{rows:,}", label, extent("passes"), extent("charged_bytes", 1e6, ".1f"),
                     extent("source_cpu_us", span*10000, ".2f"), extent("source_statements", span, ".1f"),
                     extent("source_buffer_accesses", span), extent("p95_us", 1000, ".2f"),
                     extent("p99_us", 1000, ".2f"), extent("late")]
            yield "| " + " | ".join(cells) + " |"
    yield ""
    yield "## Jointly qualifying trials"
    yield ""
    yield ("[derived] Pair methods within the same block, size and probe schedule. Drop a pair if either "
           "member misses any limit. Negative differences mean the Hub had lower visibility p95. "
           "Differences are descriptive and include polling and scheduling noise.")
    yield ""
    yield "| Keys | Position | Hub page | Eligible | Hub minus Snapshot p95 in ms | Median difference in ms |"
    yield "|---:|---|---:|---:|---:|---:|"
    for rows in (2048, 16384):
        for position in (False, True):
            group = [r for r in paired if r["interval"] and r["rows"] == rows and r["inside"] == position]
            for page in (256, 4096):
                deltas = []
                for block in (1, 2, 3):
                    arms = {method(r): r for r in group if r["rep"] == block}
                    s, h = arms["Snapshot"], arms[f"Hub {page:,}"]
                    if not (h["violations"] or s["violations"]):
                        deltas.append(h["observed_p95_us"] - s["observed_p95_us"])
                delta = " / ".join(map(show, deltas)) or "n/a"
                med = show(median(deltas)) if deltas else "n/a"
                yield (f'| {rows:,} | {"Inside" if position else "Tail"} | {page:,} | '
                       f'{len(deltas)}/3 | {delta} | {med} |')
    yield ""
    yield "## Wider spacing after the CPU misses"
    yield ""
    yield ("[derived] Keep the larger workload and the same thresholds but start no faster than once "
           "every two seconds. This separate follow-up was chosen after observing CPU misses. "
           "Columns show all three trials in block order. The CPU ceiling per trial is three seconds. "
           "Only differences in blocks where both methods qualify are shown. The [raw trials](visibility-spaced.ndjson) "
           "use the same fields as the first comparison.")
    yield ""
    def follow_up(cells):
        yield ("| Position | Method | Visibility p50 ms | Visibility p95 ms | Observer CPU s | "
               "App p99 ms | Missed limits by block | p95 difference vs Snapshot ms |")
        yield "|---|---|---:|---:|---:|---:|---|---:|"
        for inside in (False, True):
            trials = [r for r in cells if r["inside"] == inside]
            by_block = {r["rep"]: r for r in trials if r["mode"] == "Snapshot"}
            for label in ("Snapshot", "Hub 256", "Hub 4,096"):
                group = [r for r in trials if method(r) == label]
                if [r["rep"] for r in group] != [1, 2, 3]:
                    raise ValueError("incomplete visibility blocks")
                misses = [f'{r["rep"]} ({", ".join(r["violations"])})' for r in group if r["violations"]]
                costs = " / ".join(f'{r["source_cpu_us"]/1e6:.2f}' for r in group)
                diff = []
                if label != "Snapshot":
                    for r in group:
                        other = by_block[r["rep"]]
                        diff.append("n/a" if r["violations"] or other["violations"] else
                                    show(r["observed_p95_us"] - other["observed_p95_us"]))
                yield (f'| {"Inside" if inside else "Tail"} | {label} | {values(group, "observed_p50_us")} | '
                       f'{values(group, "observed_p95_us")} | {costs} | {values(group, "p99_us")} | '
                       f'{", ".join(misses) or "none"} | {" / ".join(diff) or "reference"} |')

    yield from follow_up(report["visibility-spaced"]["trials"])
    yield ""
    yield "## Higher Hub byte setting under the same common limits"
    yield ""
    yield ("[derived] Fresh [trials](visibility-relaxed.ndjson) with the Hub meter at 1,000 MB/s "
           "and the same whole-window allowances. Both placements, three rotated blocks and a new "
           "Snapshot run in every block. Negative differences favor the Hub. A failed pair is n/a. "
           "Keep the larger bursts in mind when comparing these settings.")
    relaxed = report["visibility-relaxed"]["trials"]
    for rows, interval in ((2048, 200), (16384, 1500), (16384, 2000)):
        yield ""
        yield f"### {rows:,} initial keys, {interval:,} ms between starts"
        yield ""
        yield from follow_up([r for r in relaxed if (r["rows"], r["interval"]) == (rows, interval)])
    yield ""
    yield "## Unpaced diagnostics"
    yield ""
    yield ("[measured] One instrumented run per cell. Meter gives the Hub byte setting in decimal MB/s. "
           "Gap is the median interval between starts. Pass time excludes the final quiet traversal. "
           "CPU columns sum process or observer backend seconds across the entire run through drain. "
           "Host CPU includes workload generation, delivery and foreground writers. Read the diagnostic "
           "results separately from the repeated trials above.")
    yield ""
    yield "| Keys | Method | Meter | Passes | Median pass ms | Gap ms | Visible p95 ms | Host CPU s | Source CPU s |"
    yield "|---:|---|---:|---:|---:|---:|---:|---:|---:|"
    for r in profile:
        meter = r["meter_mb"] if r["mode"] == "Zerocdc" else "n/a"
        yield (f'| {r["rows"]:,} | {method(r)} | {meter} | {r["passes"]} | {show(r["pass_p50_us"])} | '
               f'{show(r["gap_p50_us"])} | {show(r["observed_p95_us"])} | {r["process_cpu_us"]/1e6:.2f} | '
               f'{r["source_cpu_us"]/1e6:.2f} |')


def clocks(report):
    for prefix, arm in [("Writer", "baseline"), ("Scan", "mixed")]:
        bins = report[f"{arm}-first"]["by_scheduled_arrival"]
        if [row["second"] for row in bins] != list(range(120)):
            raise ValueError("figure requires all 120 one-second intervals")
        for clock in ("response", "service"):
            values = [row[f"p95_{clock}_us"] / 1000 for row in bins]
            if not all(0.1 <= v <= 10000 for v in values):
                raise ValueError("writer clocks outside plotted range")
            pairs = ",".join(f"{i}.5/{v:.3f}" for i, v in enumerate(values))
            yield rf"\def\{prefix}{clock.title()}{{{pairs}}}"
            # Step plots hold each measured percentile over its own one-second bin.
            limit = 2000 if clock == "response" else 40
            if max(values) > limit:
                raise ValueError(f"expand {clock} axis before typesetting")
            steps = " ".join(f"({i},{v/limit:.7f})({i+1},{v/limit:.7f})"
                             for i, v in enumerate(values))
            yield rf"\def\{prefix}{clock.title()}Path{{{steps}}}"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    report = json.loads(Path("benchmarks/observations/summary.json").read_text())
    for path, lines in [
        (Path("benchmarks/observations/visibility.md"), visibility_notes(report)),
        (Path("paper/sections/writer-rows.tex"), writers(report)),
        (Path("paper/figures/writer-data.tex"), clocks(report)),
        (Path("paper/figures/warmed-data.tex"), warm_plot(report)),
    ]:
        body = "\n".join(lines)
        # The caller ends the last row before the next rule.
        if path.name.endswith("-rows.tex"):
            body = body.removesuffix(r"\\")
        body += "\n"
        if args.check:
            if path.read_text() != body:
                raise SystemExit(f"Stale paper table {path}")
        else:
            path.write_text(body)


if __name__ == "__main__":
    main()
