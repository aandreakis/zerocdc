"""Fixed-cut observer costs. Only scripts/cost.sh provisions the two private servers."""
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import tempfile
import time

from run_revision import provenance

ROWS, PAGE, DEADLINE_MS = 512, 64, 500
PASSES = [
    ("bootstrap", 1000, 100_000_000),
    ("reference", 1000, 100_000_000),
    ("calls", 8, 100_000_000),
    ("bytes", 1000, 1_000_000),
]


def emit(**fields):
    print(json.dumps(fields, sort_keys=True), flush=True)


def output(*cmd, **kwargs):
    return subprocess.check_output(cmd, text=True, timeout=60, **kwargs).strip()


def sql(container, statement):
    return output("docker", "exec", container, "psql", "-X", "-v", "ON_ERROR_STOP=1",
                  "-U", "postgres", "-Aqt", "-d", "demo", "-c", statement)


def endpoint(container, project, role):
    actual = output("docker", "inspect", "--format",
                    '{{index .Config.Labels "com.docker.compose.project"}}', container)
    addr = output("docker", "port", container, "5432/tcp")
    if actual != project or not re.fullmatch(r"127\.0\.0\.1:[0-9]+", addr):
        raise RuntimeError("expected private cost fixture on loopback")
    return f"postgresql://{role}:demo@{addr}/demo"


def counters(source):
    # Refuse a global cgroup or a different interface layout.
    snapshot = output("docker", "exec", source, "sh", "-ec", """
        test "$(cat /proc/self/cgroup)" = '0::/'
        cat /sys/fs/cgroup/cpu.stat
        cat /proc/net/dev
    """)
    cpu, = [int(s.split()[1]) for s in snapshot.splitlines() if s.startswith("usage_usec ")]
    net, = [s.split() for s in snapshot.splitlines() if s.strip().startswith("eth0:")]
    return dict(cpu_us=cpu, rx_bytes=int(net[1]), tx_bytes=int(net[9]))


def waits(source):
    log = output("docker", "logs", source, stderr=subprocess.STDOUT)
    if "cost fixture ready" not in log:
        raise RuntimeError("source log marker unavailable")
    return len(re.findall(r"cost:observer:LOG:\s+process \d+ still waiting for ", log))


def statements(source):
    return json.loads(sql(source, """
        SELECT json_build_object('calls',sum(calls), 'rows',sum(rows),
            'range_calls',sum(calls) FILTER (WHERE query LIKE '% BETWEEN %'),
            'range_rows',sum(rows) FILTER (WHERE query LIKE '% BETWEEN %'),
            'exec_ms',sum(total_exec_time), 'shared_hits',sum(shared_blks_hit),
            'shared_reads',sum(shared_blks_read), 'shared_dirtied',sum(shared_blks_dirtied))
        FROM pg_stat_statements WHERE userid='observer'::regrole AND toplevel
    """))


def changed_pages(before, after):
    size = int.from_bytes(after[16:18], "big")
    if size == 1:
        size = 65536
    return sum(size for i in range(0, len(after), size)
               if before[i:i + size] != after[i:i + size])


def run(path, init):
    args = ["target/release/zerocdc", "run", path / "pipeline.json", "--once"]
    if init:
        args.append("--init")
    blocks = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock
    start = time.monotonic()
    report = json.loads(output(*args))
    elapsed = (time.monotonic() - start) * 1000
    blocks = resource.getrusage(resource.RUSAGE_CHILDREN).ru_oublock - blocks
    route, = report["routes"]
    if not report["healthy"] or any(route[k] for k in (
            "pending_pages", "active", "uncertain", "membership_pending", "recovery_pending")):
        raise RuntimeError("incomplete pass")
    return report, route["published_items"], blocks, elapsed


def experiment(path, source, target, width):
    table = f"public.cost_{width}"
    ddl = f"""CREATE TABLE {table}(id BIGINT PRIMARY KEY, body TEXT NOT NULL);
              ALTER TABLE {table} ALTER COLUMN body SET STORAGE EXTERNAL;"""
    sql(source, ddl + f"""GRANT SELECT ON {table} TO observer;
        INSERT INTO {table} SELECT k,lpad(k::text,{width},'0') FROM generate_series(1,{ROWS}) k;
        ANALYZE {table}""")
    sql(target, ddl + f"GRANT SELECT, INSERT, UPDATE ON {table} TO publisher")
    state = path / "data"
    db = state / "hub.sqlite"
    hub = dict(state_dir=str(state), storage="inventory", page_rows=PAGE, pending_pages=16)
    route = dict(id="report", target=table, url_env="PG_TARGET_URL", sink="postgres")
    config = dict(source=dict(type="postgres", url_env="SOURCE_URL"), hub=hub,
                  tables=[dict(name=table, columns=dict(body="text"), routes=[route])])
    previous = 0
    for i, (phase, calls, rate) in enumerate(PASSES):
        hub.update(read_calls_per_second=calls, bytes_per_second=rate)
        (path / "pipeline.json").write_text(json.dumps(config))
        before = db.read_bytes() if i else b""
        sql(source, "SELECT pg_stat_statements_reset()")
        waiting = waits(source)
        if i:
            sql(source, f"UPDATE {table} SET body=repeat('{i}',{width}) WHERE id IN (1,{ROWS})")
        ack = time.monotonic()
        start = counters(source)
        report, total, blocks, elapsed = run(path, i == 0)
        end = counters(source)
        query = f"SELECT json_agg(json_build_array(id,body) ORDER BY id) FROM {table}"
        visible = sql(target, query)
        lag = (time.monotonic() - ack) * 1000
        expected = [[k, str(i) * width if i and k in (1, ROWS) else str(k).zfill(width)]
                    for k in range(1, ROWS + 1)]
        if json.loads(visible) != expected or json.loads(sql(source, query)) != expected:
            raise RuntimeError(f"reader mismatch at {phase}, width {width}")
        stats = statements(source)
        if (stats["range_calls"] != report["meter_calls"] or stats["range_calls"] != 1 + ROWS // PAGE
                or stats["range_rows"] != ROWS + 1
                or stats["calls"] <= stats["range_calls"] or total - previous != (2 if i else ROWS)):
            raise RuntimeError(f"unexpected read or publication counts at {phase}: {stats}")
        emit(phase=phase, width=width, calls_per_s=calls, bytes_per_s=rate,
             logical_calls=report["meter_calls"], projected_bytes=report["meter_bytes"],
             observer=stats, lock_wait_messages=waits(source) - waiting,
             source_container={k: end[k] - start[k] for k in start},
             hub_output_blocks=blocks, sqlite_changed_page_bytes=changed_pages(before, db.read_bytes()),
             store_bytes=report["store_bytes"], published_items=total - previous,
             exact=True, run_ms=elapsed, ack_to_exact_read_ms=lag if i else None,
             run_over_budget=elapsed > DEADLINE_MS if i else None)
        previous = total


def main(name, source, target):
    if not re.fullmatch("zcdc-cost-[0-9a-f]{24}", name) or not all(
            re.fullmatch("[0-9a-f]{64}", c) for c in (source, target)):
        raise RuntimeError("use bash scripts/cost.sh")
    os.environ["SOURCE_URL"] = endpoint(source, name + "-source", "observer")
    os.environ["PG_TARGET_URL"] = endpoint(target, name + "-target", "publisher")
    sql(source, """CREATE EXTENSION pg_stat_statements;
        CREATE ROLE observer LOGIN PASSWORD 'demo';
        ALTER ROLE observer SET default_transaction_read_only = on;
        GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO observer;
        DO $$ BEGIN RAISE LOG 'cost fixture ready'; END $$""")
    sql(target, """CREATE ROLE publisher LOGIN PASSWORD 'demo';
        GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO publisher""")
    emit(phase="setup", rows=ROWS, page=PAGE, pass_budget_ms=DEADLINE_MS,
         **provenance(),
         image=output("docker", "inspect", "-f", "{{.Config.Image}}", source),
         engine=sql(source, "SHOW server_version"), block_bytes=int(sql(source, "SHOW block_size")),
         docker=output("docker", "info", "-f", "{{.ServerVersion}} {{.Architecture}} {{.NCPU}} {{.MemTotal}}"))
    for width in (64, 4096):
        with tempfile.TemporaryDirectory(dir=".local") as root:
            experiment(Path(root), source, target, width)


if __name__ == "__main__":
    main(*sys.argv[1:])
