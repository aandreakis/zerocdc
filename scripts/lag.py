"""Five managed readers on the private PostgreSQL project from lag.sh."""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import re
import select
import sqlite3
import subprocess
import sys
import tempfile
import time

from run_revision import provenance

ROUTES = ("r1", "r2", "r3", "r4", "r5")
LAG = ROUTES[-1]
ROWS, CHANGED, WIDTH, LOCK_MS = 128, 96, 512, 2500
HUB = dict(page_rows=16, pending_pages=3, read_calls_per_second=12,
           bytes_per_second=8_000_000, max_store_mb=32, timeout_ms=10000)
PSQL = ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "demo"]


def emit(**data):
    print(json.dumps(data, sort_keys=True), flush=True)


def output(*command, **options):
    return subprocess.check_output(command, timeout=30, text=True, **options).strip()


def sql(pg, statement):
    return output("docker", "exec", pg, *PSQL, "-c", statement)


def setup(pg, schema):
    ddl = [f"""CREATE SCHEMA {schema};
        GRANT USAGE ON SCHEMA {schema} TO publisher;
        CREATE TABLE {schema}.src (id bigint PRIMARY KEY, body text NOT NULL);
        GRANT USAGE ON SCHEMA {schema} TO observer;
        GRANT SELECT ON {schema}.src TO observer;
        INSERT INTO {schema}.src SELECT k, lpad(k::text,{WIDTH},'a')
            FROM generate_series(1,{ROWS}) k"""]
    for r in ROUTES:
        ddl.append(f"""CREATE TABLE {schema}.{r} (LIKE {schema}.src INCLUDING ALL);
            CREATE TABLE {schema}.{r}_floor (key_id bigint PRIMARY KEY, version bigint NOT NULL);
            GRANT SELECT,INSERT,UPDATE ON {schema}.{r}, {schema}.{r}_floor TO publisher""")
    sql(pg, ";".join(ddl))


@contextmanager
def share_lock(pg, schema):
    with subprocess.Popen(["docker", "exec", "-i", pg, *PSQL], text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as client:
        try:
            print(f"""BEGIN;
                SET LOCAL idle_in_transaction_session_timeout='60s';
                SET LOCAL statement_timeout='5s';
                LOCK TABLE {schema}.{LAG} IN SHARE MODE;
                SELECT pg_backend_pid();""", file=client.stdin, flush=True)
            if not select.select([client.stdout], [], [], 10)[0]:
                raise RuntimeError("lock holder did not respond")
            holder = int(client.stdout.readline())
            yield holder
            client.stdin.write("ROLLBACK;\n")
        finally:
            client.stdin.close()
            try:
                client.wait(timeout=10)
            except subprocess.TimeoutExpired:
                client.kill()
                raise
        if client.returncode:
            raise RuntimeError("lock holder failed")


def waiter(pg, schema, holder):
    pid = sql(pg, f"""SELECT l.pid FROM pg_locks l JOIN pg_stat_activity a USING(pid)
        WHERE relation='{schema}.{LAG}'::regclass AND NOT granted
          AND mode='RowExclusiveLock' AND usename='publisher'
          AND {holder}=ANY(pg_blocking_pids(l.pid))""")
    return int(pid) if pid else None


def check_cut(pg, schema, changed, holder):
    # A single reader snapshot, independent of the Hub and its value encoding.
    select_all = " UNION ALL ".join(
        f"SELECT '{r}', id, body FROM {schema}.{r}" for r in ("src", *ROUTES))
    images = {r: {} for r in ("src", *ROUTES)}
    for line in sql(pg, select_all).splitlines():
        r, key, body = line.split("|")
        images[r][int(key)] = body
    old = {k: str(k).rjust(WIDTH, "a") for k in range(1, ROWS + 1)}
    current = old.copy()
    if changed:
        current.update({k: str(k).rjust(WIDTH, "b") for k in range(1, CHANGED + 1)})
    for r, image in images.items():
        if image != (old if holder and r == LAG else current):
            raise RuntimeError(f"unexpected SQL cut for {schema}.{r}")
    if holder and sql(pg, f"""SELECT count(*) FROM pg_locks WHERE pid={holder}
            AND relation='{schema}.{LAG}'::regclass AND mode='ShareLock' AND granted""") != "1":
        raise RuntimeError("fixture lock disappeared before the reader check")
    return {r: sum(images[r][k] != v for k, v in images["src"].items()) for r in ROUTES}


def writes(pg, schema):
    # Managed apply runs the floor upsert before attempting the reader upsert.
    # pg_stat_statements counts completed statements even if the transaction later aborts.
    totals = sql(pg, """SELECT coalesce(json_agg(json_build_array(query, calls, rows)), '[]')
        FROM pg_stat_statements
        WHERE userid='publisher'::regrole AND toplevel AND query LIKE 'INSERT INTO %'""")
    counts = {}
    for query, calls, rows in json.loads(totals):
        match = re.match(rf'INSERT INTO "{schema}"\."(r[1-5](?:_floor)?)" ', query)
        if not match or match[1] in counts:
            raise RuntimeError("unexpected publisher statement statistics")
        counts[match[1]] = (int(calls), int(rows))
    return counts


def queue(path):
    with closing(sqlite3.connect(f"file:{path}/data/hub.sqlite?mode=ro", uri=True)) as db:
        return [(r, int(tried > 0), [item["key"] for item in json.loads(blob)]) for r, tried, blob in
                db.execute("SELECT r,tried,payload FROM batches ORDER BY r,ord")]


def sample(path):
    size = 0
    for part in (path / "data").glob("hub.sqlite*"):
        try:
            size += part.stat().st_size
        except FileNotFoundError:
            pass  # SQLite may already have retired a journal.
    return size


def invoke(pg, path, schema, init, holder):
    sql(pg, "SELECT pg_stat_statements_reset()")
    argv = ["target/release/zerocdc", "run", path / "pipeline.json", "--once"]
    if init:
        argv.append("--init")
    peak, blocked = 0, None
    start = time.monotonic()
    with tempfile.TemporaryFile() as stdout, subprocess.Popen(argv, stdout=stdout) as child:
        try:
            while child.poll() is None:
                peak = max(peak, sample(path))
                if time.monotonic() - start > 35:
                    raise RuntimeError("pass exceeded watchdog")
                if holder and not blocked:
                    blocked = waiter(pg, schema, holder)
                time.sleep(0.02)
        finally:
            if child.poll() is None:
                child.kill()
        elapsed = round(1000 * (time.monotonic() - start))
        stdout.seek(0)
        report = json.load(stdout)
    if child.returncode != int(bool(holder)) or report["healthy"] != (holder is None):
        raise RuntimeError(f"unexpected Hub result for {schema}")
    if holder:
        log = output("docker", "logs", pg, stderr=subprocess.STDOUT)
        if not blocked or len(re.findall(
                rf"lag:publisher:{blocked}:ERROR:\s+canceling statement due to lock timeout", log)) != 1:
            raise RuntimeError("missing observed write wait or PostgreSQL lock timeout")
    return report, dict(sampled_peak_bytes=max(peak, sample(path)), cli_ms=elapsed,
                        holder_pid=holder, blocked_pid=blocked)


def trial(pg, root, storage, arm):
    schema = f"{storage}_{arm}"
    setup(pg, schema)
    path = root / schema
    path.mkdir()
    config = {
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": dict(HUB, state_dir=str(path / "data"), storage=storage),
        "tables": [{"name": f"{schema}.src", "columns": {"body": "text"}, "routes": [
            dict(id=r, target=f"{schema}.{r}", url_env="PG_TARGET_URL", sink="postgres",
                 profile="managed", floor_table=f"{schema}.{r}_floor") for r in ROUTES]}]}
    (path / "pipeline.json").write_text(json.dumps(config))
    previous = {r: 0 for r in ROUTES}
    cells = []

    def run(phase, holder=None):
        init = phase == "bootstrap"
        report, metrics = invoke(pg, path, schema, init, holder)
        mismatch = check_cut(pg, schema, not init, holder)
        scan = report["tables"][f"{schema}.src"]
        if scan["cursor"] or scan["error"] or scan["generation"] != len(cells) + 1:
            raise RuntimeError("incomplete shared pass")
        counts = writes(pg, schema)
        pending = queue(path)
        page, cap = HUB["page_rows"], HUB["pending_pages"]
        expected = [(LAG, int(i == 0), list(range(i*page+1, (i+1)*page+1))) for i in range(cap)]
        if pending != (expected if holder else []):
            raise RuntimeError(f"unexpected queued pages {pending}")
        routes = {}
        for d in report["routes"]:
            r = d["route"]
            failed = bool(holder and r == LAG)
            if (any(d[k] for k in ("held", "active", "uncertain", "membership_pending"))
                    or bool(d["error"]) != failed or d["recovery_pending"] != failed
                    or d["pending_pages"] != (cap if failed else 0)):
                raise RuntimeError(f"unexpected delivery state {d}")
            attempts, attempted = counts.get(r + "_floor", (0, 0))
            batches, applied = counts.get(r, (0, 0))
            published = d["published_items"] - previous[r]
            previous[r] = d["published_items"]
            if (attempts != batches + int(failed) or attempted != applied + page * int(failed)
                    or published != applied or (failed and published)
                    or (not failed and (r != LAG or arm == "control" or phase != "repeat")
                        and published != (ROWS if init or storage == "bounded"
                                          else CHANGED if phase == "update" else 0))):
                raise RuntimeError(f"publisher statistics disagree for {r}")
            routes[r] = dict(attempts=attempts, attempted_items=attempted, published=published,
                             mismatches=mismatch[r], pending_pages=d["pending_pages"],
                             recovery_pending=d["recovery_pending"], error=d["error"])
        if set(routes) != set(ROUTES):
            raise RuntimeError("missing route")
        calls, size = report["meter_calls"], report["meter_bytes"]
        full_calls = ROWS // page + 1
        recovering = arm == "lag" and phase == "repeat"
        if not recovering:
            valid_reads = calls == full_calls and (not cells or size == cells[0]["projected_bytes"])
            recovery_scans = 0
        elif storage == "bounded":
            valid_reads = calls == 2 * full_calls and size == 2 * cells[0]["projected_bytes"]
            recovery_scans = 1
        else:
            spilled_calls = (CHANGED - cap * page) // page
            valid_reads = (calls == full_calls + spilled_calls
                           and cells[0]["projected_bytes"] < size < 2 * cells[0]["projected_bytes"])
            recovery_scans = 1
        if not valid_reads:
            raise RuntimeError("unexpected source reads, projection bytes or spill on healthy routes")
        cell = dict(phase=phase, storage=storage, arm=arm, routes=routes, queued=pending,
                    source_calls=calls, projected_bytes=size, recovery_scans=recovery_scans,
                    sqlite_bytes=report["store_bytes"],
                    **metrics)
        cells.append(cell)
        emit(**cell)

    run("bootstrap")
    sql(pg, f"UPDATE {schema}.src SET body=lpad(id::text,{WIDTH},'b') WHERE id<={CHANGED}")
    if arm == "lag":
        with share_lock(pg, schema) as holder:
            run("update", holder)
    else:
        run("update")
    run("repeat")
    return cells[1:]


def totals(cells):
    result = {k: sum(c[k] for c in cells) for k in ("source_calls", "projected_bytes")}
    for r in ROUTES:
        for k in ("attempts", "attempted_items", "published"):
            result[f"{r}_{k}"] = sum(c["routes"][r][k] for c in cells)
    return result


def main(project, pg):
    if not re.fullmatch(r"zcdc-lag-[0-9a-f]{24}", project) or not re.fullmatch(r"[0-9a-f]{64}", pg):
        raise RuntimeError("use bash scripts/lag.sh")
    label = output("docker", "inspect", "--format",
                   '{{index .Config.Labels "com.docker.compose.project"}}', pg)
    addr = output("docker", "port", pg, "5432/tcp")
    if label != project or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", addr):
        raise RuntimeError("expected disposable loopback PostgreSQL fixture")
    os.environ.update(SOURCE_URL=f"postgresql://observer:demo@{addr}/demo",
                      PG_TARGET_URL=f"postgresql://publisher:demo@{addr}/demo")
    sql(pg, f"CREATE EXTENSION pg_stat_statements; ALTER ROLE publisher SET lock_timeout='{LOCK_MS}ms'")
    emit(phase="setup", **provenance(),
         image=output("docker", "inspect", "--format", "{{.Config.Image}}", pg),
         postgres=sql(pg, "SHOW server_version"),
         docker=output("docker", "info", "--format", "{{.ServerVersion}} {{.Architecture}} {{.NCPU}} {{.MemTotal}}"),
         rows=ROWS, width=WIDTH, changed=CHANGED, lock_timeout_ms=LOCK_MS, hub=HUB)
    with tempfile.TemporaryDirectory(dir=".local") as root:
        for storage in ("inventory", "bounded", "image"):
            control = totals(trial(pg, Path(root), storage, "control"))
            lag = totals(trial(pg, Path(root), storage, "lag"))
            emit(phase="lag_minus_control", storage=storage, **{k: lag[k]-control[k] for k in lag})


if __name__ == "__main__":
    main(*sys.argv[1:])
