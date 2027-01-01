"""Bracket observation age and collect process write counters on a closed domain."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

from mixed import HUB, pages
from run_revision import provenance
from scale import emit, sql

ROWS = 4096
WIDTH = 256
PAGES = (64, 512)
MODES = ("inventory", "image", "bounded")
PHASES = ("bootstrap", "unchanged", "endpoints")


def accounting(root, pid):
    if sys.platform == "darwin":
        counters = subprocess.check_output([root / "process_bytes", str(pid)], timeout=5, text=True)
        disk, logical = map(int, counters.split())
        return dict(written_bytes=disk, logical_writes=logical)
    entries = Path(f"/proc/{pid}/io").read_text().splitlines()
    counters = {k.rstrip(":"): int(v) for k, v in (s.split() for s in entries)}
    return dict(written_bytes=counters["write_bytes"], cancelled_write_bytes=counters["cancelled_write_bytes"])


def measure(root, command, witness=None):
    # A wait without reaping keeps the child's accounting available at exit.
    start = time.monotonic_ns()
    seen = None
    with subprocess.Popen(command, stdout=subprocess.PIPE) as child:
        try:
            while os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG) is None:
                if witness and seen is None and witness():
                    seen = time.monotonic_ns()
                if time.monotonic_ns() - start > 30_000_000_000:
                    raise RuntimeError("measurement timed out")
                time.sleep(.003)
            cut = time.monotonic_ns()
            counters = accounting(root, child.pid)
        except BaseException:
            child.kill()
            child.wait()
            raise
        output, _ = child.communicate()
        if child.returncode or (witness and seen is None):
            raise RuntimeError("failed child or missing first-page observation")
    return output, dict(elapsed_ns=cut-start, first_page_ns=seen-start if seen else None, **counters)


def calibrate(root):
    if sys.platform == "darwin":
        subprocess.run(["cc", "-O2", "-Wall", "-Wextra", "-Werror", "scripts/process_bytes.c",
                        "-o", root / "process_bytes"], check=True)
    elif not (sys.platform == "linux" and Path("/proc/self/io").is_file()):
        raise RuntimeError("this study needs Darwin or Linux process I/O accounting")
    probe = """import os, sys, tempfile
with tempfile.TemporaryFile(dir=sys.argv[1]) as f:
    f.write(os.urandom(int(sys.argv[2])))
    f.flush()
    os.fsync(f.fileno())
"""
    controls = []
    for n in (0, 1 << 20, 4 << 20):
        _, counters = measure(root, [sys.executable, "-B", "-c", probe, root, str(n)])
        controls.append(dict(payload=n, **counters))
    if not all(abs(c["written_bytes"] - c["payload"]) <= 65536 for c in controls):
        raise RuntimeError(f"write accounting calibration failed {controls}")
    return controls


def run_case(root, storage, page):
    path = root / f"{storage}-{page}"
    path.mkdir()
    dest = f"replica.{storage}_{page}"
    sql(f"""CREATE TABLE {dest} (LIKE public.catalog INCLUDING ALL);
        GRANT SELECT,INSERT,UPDATE ON {dest} TO publisher;
        UPDATE public.catalog SET body=repeat('a',{WIDTH}) WHERE id IN (1,{ROWS})""")
    config = path / "config.json"
    config.write_text(json.dumps({
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": {"state_dir": str(path / "state"), "storage": storage, "max_store_mb": 64,
                "read_calls_per_second": ROWS // page, "bytes_per_second": 32000000,
                "page_rows": page, "pending_pages": 8},
        "tables": [{"name": "public.catalog", "columns": {"body": "text"},
                    "routes": [{"id": "report", "target": dest,
                                "sink": "postgres", "url_env": "PG_TARGET_URL"}]}],
    }))
    previous = 0
    for phase in PHASES:
        changed = phase == "endpoints"
        if changed:
            sql(f"UPDATE public.catalog SET body=repeat('b',{WIDTH}) WHERE id IN (1,{ROWS})")
        init = phase == "bootstrap"
        before = 0 if init else pages(path)
        args = [HUB, "run", config, "--once"] + (["--init"] if init else [])
        output, cost = measure(root, args, None if init else lambda: pages(path) > before)
        info = json.loads(output)
        route, = info["routes"]
        if not info["healthy"] or any(route[k] for k in (
                "pending_pages", "active", "uncertain", "membership_pending", "recovery_pending")):
            raise RuntimeError("unresolved delivery")
        count = route["published_items"] - previous
        previous += count
        completed = pages(path) - before
        if (count != (ROWS if init or storage == "bounded" else 2 * int(changed))
                or completed != ROWS // page or info["meter_calls"] != completed + 1):
            raise RuntimeError("unexpected scan or delivery count")
        # Check both sides against the generator, including absent and extra keys.
        population = f"""SELECT k AS id,repeat(CASE WHEN {changed} AND k IN (1,{ROWS})
            THEN 'b' ELSE 'a' END,{WIDTH}) AS body FROM generate_series(1,{ROWS}) AS k"""
        checks = [f"""SELECT count(*) FROM ({population}) AS a FULL JOIN {table} AS b USING(id)
            WHERE a.id IS NULL OR b.id IS NULL OR a.body IS DISTINCT FROM b.body"""
                  for table in ("public.catalog", dest)]
        wrong = list(map(int, sql(" UNION ALL ".join(checks)).splitlines()))
        if wrong != [0, 0]:
            raise RuntimeError("source or reader differs from generator")
        emit(phase=phase, storage=storage, page=page, pages=completed, wrong=wrong, published=count,
             store_bytes=info["store_bytes"], projected_bytes=info["meter_bytes"],
             calls=info["meter_calls"], **cost)


def main():
    if not re.fullmatch("footprint_[a-f0-9]{12}", os.environ.get("ZCDC_FIXTURE", "")):
        raise RuntimeError("use bash scripts/footprint.sh on a disposable fixture")
    with tempfile.TemporaryDirectory(dir=".local") as work:
        root = Path(work)
        controls = calibrate(root)
        sql(f"""CREATE TABLE public.catalog (id BIGINT PRIMARY KEY, body TEXT NOT NULL);
            GRANT SELECT ON public.catalog TO observer;
            INSERT INTO public.catalog SELECT k,repeat('a',{WIDTH}) FROM generate_series(1,{ROWS}) k""")
        emit(phase="setup", rows=ROWS, width=WIDTH, os=sys.platform,
             engine=sql("SHOW server_version"), calibration=controls, **provenance())
        for page in PAGES:
            for storage in MODES:
                run_case(root, storage, page)


if __name__ == "__main__":
    main()
