"""Fixed-cut PostgreSQL marker comparison. This fixture never invokes the Hub."""
import argparse
from contextlib import ExitStack, contextmanager
import itertools
import json
import os
from pathlib import Path
import re
import subprocess


@contextmanager
def connection(project):
    cmd = ["docker", "compose", "-f", "docker/compose.yaml", "-p", project,
           "exec", "-T", "pg", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "demo"]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as client:
        def sql(statement):
            print(statement + ";\nSELECT 'done';", file=client.stdin, flush=True)
            result = []
            for line in client.stdout:
                if line == "done\n":
                    return result
                result.append(line.strip())
            raise RuntimeError("psql closed before the statement completed")

        sql("SET statement_timeout='30s'; SET search_path=markers,pg_catalog")
        yield sql
        client.stdin.close()
        if client.wait():
            raise RuntimeError("psql failed")


SETUP = """
CREATE SCHEMA markers;
CREATE SEQUENCE positions;
CREATE TABLE business (k int PRIMARY KEY, value int NOT NULL);
CREATE TABLE retained (p bigint PRIMARY KEY, k int NOT NULL) WITH (autovacuum_enabled=false);
CREATE TABLE tagged (p bigint, k int NOT NULL, writer xid8 NOT NULL) WITH (autovacuum_enabled=false);
CREATE INDEX writers ON tagged(writer);
CREATE TABLE pending (p bigint PRIMARY KEY, k int NOT NULL) WITH (autovacuum_enabled=false);
CREATE TABLE inbox (p bigint PRIMARY KEY, k int NOT NULL)
"""


def write(count, delete=False):
    # Each allocation addresses a distinct seeded key. All arms share this writer.
    change = ("DELETE FROM business USING allocated" if delete else
              "UPDATE business SET value=p FROM allocated")
    return f"""WITH allocated AS MATERIALIZED (
          SELECT nextval('positions') p FROM generate_series(1,{count})),
        changed AS ({change} WHERE k=-p RETURNING p,k),
        a AS (INSERT INTO retained SELECT * FROM changed),
        b AS (INSERT INTO tagged SELECT *,pg_current_xact_id() FROM changed)
        INSERT INTO pending SELECT * FROM changed"""


def snapshot(sql):
    raw, = sql("SELECT pg_current_snapshot()")
    _, upper, active = raw.split(":")
    return int(upper), {int(x) for x in active.split(",") if x}, len(raw)


def candidates(old, new):
    # Completion includes rollback. An xid beyond the old upper bound may
    # already have been assigned when the first snapshot was taken.
    if old[0] > new[0]:
        raise ValueError("snapshot bounds regressed")
    return sorted((old[1] | set(range(old[0], new[0]))) - new[1])


def pairs(lines):
    return [tuple(map(int, row.split("|"))) for row in lines]


def check(actual, expected, label):
    if sorted(actual) != sorted(expected):
        raise ValueError(f"{label} disagrees with the independent cut")


def probe(sql, mode, old):
    sql("""BEGIN ISOLATION LEVEL REPEATABLE READ;
        SET LOCAL enable_seqscan=off; SET LOCAL enable_bitmapscan=off;
        SET LOCAL enable_indexonlyscan=off; SET LOCAL max_parallel_workers_per_gather=0""")
    info = {}
    current = None
    seeks = 1
    if mode == "rescan":
        table, index = "retained", "retained_pkey"
        query = "SELECT p,k FROM retained WHERE p>=1"
    elif mode == "consume":
        table, index = "pending", "pending_pkey"
        query = """WITH moved AS (DELETE FROM pending WHERE p>=1 RETURNING p,k)
            INSERT INTO inbox SELECT * FROM moved RETURNING p,k"""
    else:
        table, index = "tagged", "writers"
        current = snapshot(sql)
        ids = candidates(old, current)
        seeks = len(ids)
        info.update(previous_xip=len(old[1]), current_xip=len(current[1]),
                    previous_snapshot_bytes=old[2], current_snapshot_bytes=current[2],
                    xid_span=current[0] - old[0])
        lookup = ",".join(map(str, ids))
        query = f"SELECT p,k FROM tagged WHERE writer=ANY('{{{lookup}}}'::xid8[])"

    # Pending counters can include earlier work. Take the difference inside
    # one transaction, so no end-of-transaction flush splits the sample.
    counters = f"""SELECT pg_stat_get_xact_numscans('{index}'::regclass),
        pg_stat_get_xact_tuples_returned('{index}'::regclass),
        pg_stat_get_xact_tuples_fetched('{index}'::regclass),
        pg_stat_get_xact_numscans('{table}'::regclass)"""
    start, = sql(counters)
    found = pairs(sql(query))
    end, = sql(counters)
    stats = [int(b) - int(a) for a, b in zip(start.split("|"), end.split("|"))]
    scans, entries, fetched, sequential = stats
    if sequential or not scans or entries < fetched or fetched != len(found):
        raise RuntimeError(f"unexpected {mode} access counters {stats} for {len(found)} markers")
    sql("COMMIT")
    size, = sql(f"SELECT count(*),pg_total_relation_size('{table}') FROM {table}")
    remaining, relation_bytes = map(int, size.split("|"))
    info.update(logical_seeks=seeks, index_scans=scans, index_entries=entries,
                marker_rows=len(found), retired=len(found) if mode == "consume" else 0,
                retained_rows=remaining, relation_bytes=relation_bytes)
    return found, info, current


def cut(sql, width, prior, images, previous, settled):
    # The oracle constructs both the visible markers and complete business
    # image from the fixture schedule, independently of snapshots or scans.
    visible = prior | ({1} if settled else set())
    expected = [(-i, i if i in prior else 0) for i in range(1, width + 1)
                if not (settled and i == 1)]
    check(pairs(sql("SELECT k,value FROM business")), expected, "business")
    result = {}
    for mode, image in images.items():
        found, info, current = probe(sql, mode, previous)
        if current:
            previous = current
        wanted = visible - prior if settled and mode != "rescan" else visible
        check(found, [(p, -p) for p in wanted], mode)
        if mode == "consume":
            check(pairs(sql("SELECT p,k FROM inbox")), [(p, -p) for p in visible], "inbox")
            size, = sql("SELECT pg_total_relation_size('inbox')")
            info.update(inbox_rows=len(visible), inbox_bytes=int(size))
        if info["retained_rows"] != (0 if mode == "consume" else len(visible)):
            raise ValueError("retention mismatch")
        keys = [k for _, k in found]
        info["business_keys"] = len(keys)
        for k in keys:
            image.pop(k, None)
        lookup = ",".join(map(str, keys))
        image.update(pairs(sql(f"SELECT k,value FROM business WHERE k=ANY('{{{lookup}}}'::int[])")))
        check(image.items(), expected, mode + " image")
        result[mode] = info
    return result, previous


def cell(sql, writers, width, overlap, gap):
    sql(f"""TRUNCATE business,retained,tagged,pending,inbox;
        ALTER SEQUENCE positions RESTART WITH 1;
        INSERT INTO business SELECT -i,0 FROM generate_series(1,{width}) i""")
    images = {m: {-i: 0 for i in range(1, width + 1)} for m in ("rescan", "consume", "identity")}
    previous = snapshot(sql)
    for session in writers[:overlap]:
        session("BEGIN; " + write(1, delete=True))
    if gap:
        sql("BEGIN; " + write(gap) + "; ROLLBACK")
    sql(write(width - overlap - gap))
    allocated, = sql("SELECT last_value FROM positions")
    if int(allocated) != width:
        raise ValueError("allocation mismatch")
    prior = set(range(overlap + gap + 1, width + 1))
    # Identity runs last here, so the prior inbox commit precedes its snapshot.
    before, previous = cut(sql, width, prior, images, previous, False)
    for session in writers[1:overlap]:
        session("ROLLBACK")
    writers[0]("COMMIT")
    # Run identity first so no queue write intervenes between its snapshots.
    images = dict(reversed(list(images.items())))
    after, _ = cut(sql, width, prior, images, previous, True)
    return dict(W=width, overlap=overlap, rolled_back_before=gap, rolled_back_at_cut=overlap-1,
                visible_before=len(prior), newly_visible=1, prior=before, resolved=after, exact=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    project = Path(".local/markers-project").read_text().strip()
    if os.environ.get("ZCDC_FIXTURE") != "markers" or not re.fullmatch("zcdc-[0-9a-f]{12}", project):
        parser.error("use bash scripts/marker_sweep.sh")
    with ExitStack() as stack:
        sql = stack.enter_context(connection(project))
        writers = [stack.enter_context(connection(project)) for _ in range(4)]
        sql(SETUP)
        settings = sql("""SELECT name,setting FROM pg_settings WHERE name IN
            ('server_version','track_counts','synchronous_commit','fsync','block_size')""")
        print(json.dumps({"postgres": dict(s.split("|") for s in settings)}), flush=True)
        widths = [16] if args.smoke else [16, 256, 4096]
        for width, overlap, gaps in itertools.product(widths, (1, 4), (False, True)):
            data = cell(sql, writers, width, overlap, width // 2 if gaps else 0)
            print(json.dumps(data, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
