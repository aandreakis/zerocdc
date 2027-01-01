"""Closed key set, open-loop PostgreSQL UPDATEs, independent full-row reader cuts."""
import argparse
import gzip
import json
from contextlib import closing
import sqlite3
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

from scale import emit, sql

WIDTH = 1920
RATE = 1000
PAGE = 512
HUB = "target/release/zerocdc"


def provision(path, rows, duration):
    sql("""CREATE TABLE public.catalog (id BIGINT PRIMARY KEY, rev BIGINT NOT NULL, body TEXT NOT NULL);
           CREATE TABLE replica.catalog (LIKE public.catalog INCLUDING ALL);
           GRANT SELECT ON public.catalog TO observer;
           GRANT SELECT,INSERT,UPDATE ON replica.catalog TO publisher""")
    sql(f"""INSERT INTO public.catalog SELECT k,0,repeat(md5(k::text),{WIDTH // 32})
            FROM generate_series(1,{rows}) AS k""")
    sql("ANALYZE public.catalog")
    emit(phase="setup", rows=rows, width=WIDTH, offered_rate=RATE, seconds=duration,
         source_bytes=int(sql("SELECT pg_total_relation_size('public.catalog')")),
         server_version=sql("SHOW server_version"))
    config = path / "config.json"
    config.write_text(json.dumps({
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": {"state_dir": str(path / "state"), "storage": "inventory",
                "max_store_mb": 1536, "page_rows": PAGE, "pending_pages": 64,
                "read_calls_per_second": 150, "bytes_per_second": 32000000, "timeout_ms": 30000},
        "tables": [{"name": "public.catalog", "columns": {"body": "text", "rev": "int"},
                    "routes": [{"id": "report", "target": "replica.catalog",
                                "sink": "postgres", "url_env": "PG_TARGET_URL"}]}],
    }))
    return config


def start_writer(name, rows, seconds, log):
    # Keep the pgbench logs and script inside the disposable source container.
    command = ["docker", "compose", "-f", "docker/compose.yaml", "-p", name, "exec", "-T",
               "-u", "postgres", "pg", "sh", "-ec", f"""
        cd "$(mktemp -d)"
        cat > update.sql
        pgbench -U postgres -n -c 4 -j 2 -M prepared -R {RATE} -T {seconds} \\
          --random-seed=4719 -l -f update.sql demo
        echo LATENCIES
        cat pgbench_log.*
        """]
    stmt = f"""\\set k random(1,{rows})
        UPDATE public.catalog SET rev=rev+1,
          body=repeat(md5(id::text || '/' || (rev+1)::text),{WIDTH // 32}) WHERE id=:k;
        """
    writer = subprocess.Popen(command, text=True, stdin=subprocess.PIPE, stdout=log)
    writer.stdin.write(stmt)
    writer.stdin.close()
    return writer


def foreground(writer, log, seconds, trace):
    if writer.wait(timeout=seconds + 60):
        raise RuntimeError("foreground client failed")
    log.seek(0)
    head, delimiter, body = log.read().partition("LATENCIES\n")
    total = re.search(r"transactions actually processed:\s*(\d+)", head)
    failed = re.search(r"failed transactions:\s*(\d+)", head)
    if not (delimiter and total and failed and int(failed[1]) == 0):
        raise RuntimeError(f"invalid pgbench completion: {head[:900]}")
    # Client, ordinal, elapsed, script, seconds, microseconds, schedule lag.
    records = []
    for line in body.splitlines():
        if line.strip():
            _, _, response, _, stamp, micros, lag = map(int, line.split())
            if not 0 <= lag <= response or not 0 <= micros < 1000000:
                raise RuntimeError("invalid pgbench clock")
            records.append((stamp * 1000000 + micros, response, lag))
    if len(records) != int(total[1]) or not records:
        raise RuntimeError("incomplete pgbench transaction log")
    records.sort()
    epoch = min(t - r for t, r, _ in records)
    if trace:
        with gzip.open(trace, "xt", encoding="ascii") as stream:
            for t, response, lag in records:
                stream.write(f"{t - epoch} {response} {lag}\n")

    def percentiles(samples):
        times = sorted(samples)
        return {f"p{p}": times[(len(times) * p - 1) // 100] for p in (50, 95, 99)}

    return {"commits": len(records), "failures": 0,
            "response_us": percentiles(r for _, r, _ in records),
            "schedule_lag_us": percentiles(lag for _, _, lag in records),
            "service_us": percentiles(r - lag for _, r, lag in records),
            "span_us": records[-1][0] - epoch}


def pages(path):
    with closing(sqlite3.connect((path / "state/hub.sqlite").resolve().as_uri() + "?mode=ro",
                                 uri=True, timeout=2)) as db:
        try:
            row = db.execute("SELECT pages FROM scans WHERE t='public.catalog'").fetchone()
            return row[0] if row else 0
        except sqlite3.OperationalError:
            value, = db.execute("SELECT value FROM control").fetchone()
            return json.loads(value)["tables"]["public.catalog"]["pages"]


def concurrent(path, config, project, rows, seconds, log, trace, baseline):
    initial = pages(path)
    prior = time.monotonic()
    writer = None
    progress = {}

    def sample():
        nonlocal writer
        if writer is None:
            current = pages(path)
            if current > initial:
                progress["pages_before_launch"] = current - initial
                writer = start_writer(project, rows, seconds, log)
        elif "pages_after_writer" not in progress and writer.poll() is not None:
            progress["pages_after_writer"] = pages(path) - initial

    try:
        if baseline:
            writer = start_writer(project, rows, seconds, log)
            active = {}
        else:
            active = run(path, config, sample=sample)
        if writer is None:
            raise RuntimeError("writer never started during the scan")
        counts = foreground(writer, log, seconds, trace)
        if not baseline and "pages_after_writer" not in progress:
            progress["pages_after_writer"] = pages(path) - initial
        return {**active, **counts, **progress, "trial_ms": round(1000 * (time.monotonic() - prior))}
    finally:
        if writer is not None and writer.poll() is None:
            writer.terminate()
            writer.wait()


def run(path, config, first=False, sample=None):
    args = [HUB, "run", str(config), "--once"]
    start = time.monotonic()
    child = subprocess.Popen(args + (["--init"] if first else []), stdout=subprocess.PIPE, text=True)
    high = 0
    try:
        while child.poll() is None:
            if sample is not None:
                sample()
            try:
                high = max(high, sum(f.stat().st_size for f in (path / "state").glob("hub.sqlite*")))
            except FileNotFoundError:
                pass
            time.sleep(0.1)
        output, _ = child.communicate()
    finally:
        if child.poll() is None:
            child.terminate()
            child.wait()
    if child.returncode:
        raise RuntimeError(f"Hub failure: {output[:600]}")
    data = json.loads(output)
    route, = data["routes"]
    if (not data["healthy"] or route["pending_pages"] or route["uncertain"]
            or route["active"] or route["recovery_pending"]):
        raise RuntimeError("outstanding or unverified work")
    return {"elapsed_ms": round((time.monotonic() - start) * 1000),
            "published_total": route["published_items"], "projected_bytes": data["meter_bytes"],
            "logical_calls": data["meter_calls"], "sampled_store_bytes": high,
            "ending_store_bytes": data["store_bytes"]}


def oracle(rows):
    result = sql("""SET enable_hashjoin=off; SET enable_sort=off;
        SELECT count(*),sum(s.rev),count(*) FILTER (WHERE s.rev>0),
          count(*) FILTER (WHERE s.id IS NULL OR d.id IS NULL),
          count(*) FILTER (WHERE s.rev IS DISTINCT FROM d.rev OR s.body IS DISTINCT FROM d.body)
        FROM public.catalog s FULL JOIN replica.catalog d USING (id)""")
    count, commits, distinct, keys, wrong = map(int, result.split("|"))
    if count != rows or keys:
        raise RuntimeError("reader membership differs from the fixed domain")
    return {"source_commits": commits, "distinct_updates": distinct, "wrong": wrong}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--writer-only", action="store_true",
                   help="leave the Hub off during updates, then run the identical settling pass")
    p.add_argument("--trace", type=Path, help="new .gz file of completion, response and scheduling delay in microseconds")
    args = p.parse_args()
    if args.trace and (args.trace.exists() or not args.trace.parent.is_dir()):
        p.error("trace must be a new file in an existing directory")
    small = args.smoke
    rows, seconds = (8192, 3) if small else (2621440, 120)
    project = Path(".local/mixed-project").read_text().strip()
    if os.environ.get("ZCDC_FIXTURE") != "mixed" or not re.fullmatch("zcdc-[0-9a-f]{12}", project):
        p.error("use bash scripts/mixed.sh")
    if shutil.disk_usage(".").free < 10**10 + rows * WIDTH * 6:
        p.error("insufficient free host space")
    with tempfile.TemporaryDirectory(dir=".local") as root:
        path = Path(root)
        config = provision(path, rows, seconds)
        initial = run(path, config, True)
        cut = oracle(rows)
        emit(phase="bootstrap", **initial, **cut)
        if cut["wrong"] or cut["source_commits"]:
            raise RuntimeError("dirty initial image")
        with tempfile.TemporaryFile(mode="w+") as log:
            counts = concurrent(path, config, project, rows, seconds, log, args.trace, args.writer_only)
        cut = oracle(rows)
        if args.writer_only and cut["wrong"] != cut["distinct_updates"]:
            raise RuntimeError("writer-only trial had a sink effect")
        emit(phase="writer_only" if args.writer_only else "overlap", **counts, **cut)
        if cut["source_commits"] != counts["commits"]:
            raise RuntimeError("unaccounted source change")
        final = run(path, config)
        settled = oracle(rows)
        emit(phase="settled", **final, **settled)
        if settled["wrong"] or settled["source_commits"] != counts["commits"]:
            raise RuntimeError("incorrect final image")


if __name__ == "__main__":
    main()
