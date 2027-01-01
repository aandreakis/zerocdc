"""Repeat the overlapping writer study with three shared PostgreSQL sinks."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

import mixed
from run_revision import provenance
from scale import emit, sql

TABLES = ("catalog", "orders_two", "orders_three")


def provision(root, rows, seconds):
    path = mixed.provision(root, rows, seconds)
    config = json.loads(path.read_text())
    routes = config["tables"][0]["routes"]
    for name in TABLES[1:]:
        sql(f"""CREATE TABLE replica.{name} (LIKE public.catalog INCLUDING ALL);
            GRANT SELECT,INSERT,UPDATE ON replica.{name} TO publisher""")
        routes.append(dict(routes[0], id=name, target="replica." + name))
    path.write_text(json.dumps(config))
    return path


def oracle(rows):
    # One statement checks all four complete images at a single database cut.
    queries = [f"""
        SELECT '{name}',count(*),sum(s.rev),count(*) FILTER (WHERE s.rev>0),
          count(*) FILTER (WHERE s.id IS NULL OR d.id IS NULL),
          count(*) FILTER (WHERE s.rev IS DISTINCT FROM d.rev OR s.body IS DISTINCT FROM d.body)
        FROM public.catalog s FULL JOIN replica.{name} d USING (id)""" for name in TABLES]
    images = sql("SET enable_hashjoin=off; SET enable_sort=off; " + " UNION ALL ".join(queries))
    updates, wrong = set(), {}
    for line in images.splitlines():
        name, *fields = line.split("|")
        count, commits, distinct, keys, differences = map(int, fields)
        if count != rows or keys or name in wrong:
            raise ValueError("wrong reader membership")
        updates.add((commits, distinct))
        wrong[name] = differences
    if set(wrong) != set(TABLES) or len(updates) != 1:
        raise ValueError("incomplete comparison")
    (commits, distinct), = updates
    return dict(source_commits=commits, distinct_updates=distinct, wrong=wrong)


def free(project):
    report = subprocess.check_output(
        ["docker", "compose", "-p", project, "-f", "docker/compose.yaml", "exec", "-T", "pg",
         "df", "-Pk", "/var/lib/postgresql/data"], timeout=12, text=True)
    return min(shutil.disk_usage(".").free, 1024 * int(report.splitlines()[-1].split()[3]))


def stop(child):
    if child is not None and child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def run(config, project, phase, rows, seconds, trace):
    root = config.parent
    writer, marks = None, {}
    args = [mixed.HUB, "run", config, "--once"]
    if phase == "bootstrap":
        args.append("--init")
    prior = mixed.pages(root) if phase == "overlap" else 0
    peak, lowest = 0, free(project)
    start = time.monotonic()
    check_disk = start + 30
    with tempfile.TemporaryFile(mode="w+") as log, tempfile.TemporaryFile(mode="w+") as output:
        child = subprocess.Popen(args, stdout=output)
        try:
            while child.poll() is None:
                if time.monotonic() >= check_disk:
                    lowest = min(lowest, free(project))
                    if lowest < 5_000_000_000:
                        raise RuntimeError("less than 5 GB free on the host or fixture volume")
                    check_disk += 30
                if phase == "overlap":
                    if writer is None:
                        completed = mixed.pages(root) - prior
                        if completed:
                            marks["pages_before_launch"] = completed
                            writer = mixed.start_writer(project, rows, seconds, log)
                    elif "pages_after_writer" not in marks and writer.poll() is not None:
                        marks["pages_after_writer"] = mixed.pages(root) - prior
                try:
                    peak = max(peak, sum(p.stat().st_size for p in (root / "state").glob("hub.sqlite*")))
                except FileNotFoundError:
                    pass
                time.sleep(.1)
            elapsed = round(1000 * (time.monotonic() - start))
            output.seek(0)
            if child.returncode:
                raise RuntimeError(f"Hub failure {output.read(500)}")
            info = json.load(output)
            if phase == "overlap":
                if writer is None:
                    raise RuntimeError("no overlapping writer")
                marks.update(mixed.foreground(writer, log, seconds, trace))
                if "pages_after_writer" not in marks:
                    marks["pages_after_writer"] = mixed.pages(root) - prior
        finally:
            stop(child)
            stop(writer)
    routes = info["routes"]
    if not info["healthy"] or any(r["pending_pages"] or r["active"] or r["uncertain"]
                                  or r["recovery_pending"] or r["membership_pending"] for r in routes):
        raise RuntimeError("unfinished reader work")
    sent = {("catalog" if r["route"] == "report" else r["route"]): r["published_items"]
            for r in routes}
    if set(sent) != set(TABLES):
        raise RuntimeError("missing route")
    cut = oracle(rows)
    emit(phase=phase, elapsed_ms=elapsed, published=sent, logical_calls=info["meter_calls"],
         projected_bytes=info["meter_bytes"], sampled_store_bytes=peak,
         ending_store_bytes=info["store_bytes"], min_sampled_free_bytes=lowest, **cut, **marks)
    if phase != "overlap" and any(cut["wrong"].values()):
        raise RuntimeError(f"inexact {phase} cut")
    return cut["source_commits"], marks


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--trace", type=Path, required=True)
    args = parser.parse_args()
    if args.trace.exists() or not args.trace.parent.is_dir():
        parser.error("choose a new .gz file in an existing directory")
    fixture = os.environ["ZCDC_FIXTURE"]
    if not re.fullmatch("three_[0-9a-f]{12}", fixture):
        parser.error("use bash scripts/three.sh")
    project = Path(f".local/{fixture}-project").read_text().strip()
    if not re.fullmatch("zcdc-[0-9a-f]{12}", project):
        parser.error("expected a private fixture")
    rows, seconds = (65536, 3) if args.smoke else (2621440, 120)
    available = free(project)
    if available < max(7_000_000_000, 7 * rows * mixed.WIDTH):
        parser.error("insufficient host or fixture free space")
    emit(phase="allocation", tables=TABLES, free_bytes=available, **provenance())
    with tempfile.TemporaryDirectory(dir=".local") as directory:
        path = provision(Path(directory), rows, seconds)
        def measure(phase):
            return run(path, project, phase, rows, seconds, args.trace)
        if measure("bootstrap")[0]:
            raise RuntimeError("dirty start")
        commits, marks = measure("overlap")
        if commits != marks["commits"] or measure("settled")[0] != commits:
            raise RuntimeError("unaccounted commit")
        if not 0 < marks["pages_before_launch"] < marks["pages_after_writer"] < rows // mixed.PAGE:
            raise RuntimeError("writer not contained in scan")


if __name__ == "__main__":
    main()
