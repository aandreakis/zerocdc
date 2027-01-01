"""Fixed-cut PostgreSQL experiment. Run from the project root on a private fixture."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


def sql(statement):
    return subprocess.check_output(
        ["bash", "scripts/demo.sh", "sql", "-Aqt", "-c", statement], text=True
    ).strip()


def emit(**data):
    print(json.dumps(data, sort_keys=True), flush=True)


def run(path, phase, expected, n):
    argv = ["target/release/zerocdc", "run", str(path / "pipeline.json"), "--once"]
    if phase == "bootstrap":
        argv.append("--init")
    start = time.monotonic()
    child = subprocess.Popen(argv, stdout=subprocess.PIPE, text=True)
    high = 0
    while child.poll() is None:
        try:
            high = max(high, sum(f.stat().st_size for f in (path / "data").glob("hub.sqlite*")))
        except FileNotFoundError:
            pass  # the rollback journal can disappear between glob and stat
        time.sleep(0.05)
    result, _ = child.communicate()
    elapsed = time.monotonic() - start
    if child.returncode:
        raise RuntimeError(f"run failed ({child.returncode}) {result[:1500]}")
    report = json.loads(result)
    route, = report["routes"]
    if not report["healthy"] or route["pending_pages"] or route["uncertain"] or route["active"]:
        raise RuntimeError("unresolved work")
    # A separate SQL session compares complete live values on both sides of the cut.
    wrong = int(sql("""SELECT count(*) FROM public.catalog a FULL JOIN replica.catalog b USING (id)
                    WHERE a.id IS NULL OR b.id IS NULL OR a.body IS DISTINCT FROM b.body"""))
    target_rows = int(sql("SELECT count(*) FROM replica.catalog"))
    if target_rows != n or (expected and sql("SELECT body FROM replica.catalog WHERE id=2") != "wrong"):
        raise RuntimeError("unexpected key set or displaced silent edit")
    if phase == "follow_with_point_repair" and (
            len(report["jobs"]) != 1 or report["jobs"][0]["visible_ms"] is None):
        raise RuntimeError("point repair still pending")
    emit(phase=phase, elapsed_ms=round(elapsed * 1000), source_calls=report["meter_calls"],
         projected_bytes=report["meter_bytes"], published_items_total=route["published_items"],
         sqlite_bytes=report["store_bytes"], sampled_store_bytes=high, mismatches=wrong,
         target_rows=target_rows, silent_key=2 if expected else None)
    if wrong != expected:
        raise RuntimeError(f"expected {expected} mismatches, got {wrong}")


def experiment(path, args):
    # The operator provisions a fresh independent relation pair with uncompressed text.
    sql("""CREATE TABLE public.catalog(id BIGINT PRIMARY KEY, body TEXT NOT NULL);
           CREATE TABLE replica.catalog(LIKE public.catalog INCLUDING ALL);
           ALTER TABLE public.catalog ALTER COLUMN body SET STORAGE EXTERNAL;
           ALTER TABLE replica.catalog ALTER COLUMN body SET STORAGE EXTERNAL;
           GRANT SELECT ON public.catalog TO observer;
           GRANT SELECT,INSERT,UPDATE ON replica.catalog TO publisher""")
    sql(f"""INSERT INTO public.catalog SELECT k,repeat(md5(k::text),{args.width // 32})
            FROM generate_series(1,{args.rows}) k""")
    sql("ANALYZE public.catalog")
    emit(phase="setup", n=args.rows, width=args.width, page=args.page, bytes_per_second=args.rate,
         source_relation_bytes=int(sql("SELECT pg_total_relation_size('public.catalog')")),
         server_version=sql("SHOW server_version"))
    f = path / "pipeline.json"
    f.write_text(json.dumps({
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": {"state_dir": str(path / "data"), "storage": "inventory", "max_store_mb": 512,
                "read_calls_per_second": 100, "bytes_per_second": args.rate, "timeout_ms": 30000,
                "pending_pages": 8, "page_rows": args.page},
        "tables": [{"name": "public.catalog", "columns": {"body": "text"}, "routes": [{
            "id": "report", "target": "replica.catalog", "url_env": "PG_TARGET_URL",
            "sink": "postgres"}]}]
    }))
    run(path, "bootstrap", 0, args.rows)
    sql("UPDATE public.catalog SET body=repeat('y',length(body)) WHERE id IN (1,(SELECT max(id) FROM public.catalog))")
    sql("UPDATE replica.catalog SET body='wrong' WHERE id=2")
    run(path, "two_changes_and_one_silent_edit", 1, args.rows)
    subprocess.run(["target/release/zerocdc", "refresh", "public.catalog", "--config", str(f),
                    "--route", "report", "--key", "2", "--id", "fix"], check=True, stdout=subprocess.DEVNULL)
    run(path, "follow_with_point_repair", 0, args.rows)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=250000)
    p.add_argument("--width", type=int, default=20000)
    p.add_argument("--page", type=int, default=128)
    p.add_argument("--rate", type=int, default=32000000)
    a = p.parse_args()
    if a.rows < 3 or a.width <= 0 or a.width % 32 or a.rows * a.width > 10000000000:
        p.error("use at least three rows, width a positive multiple of 32, up to 10 GB")
    if shutil.disk_usage(".").free < 5 * a.rows * a.width + 10000000000:
        p.error("insufficient host storage for disposable copies and journals")
    if os.environ.get("ZCDC_FIXTURE") != "scale":
        p.error("use bash scripts/scale.sh on an isolated fixture")
    with tempfile.TemporaryDirectory(dir=".local") as root:
        experiment(Path(root), a)
