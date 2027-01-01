"""Force a shared overwrite between PostgreSQL commit and readback, via coexist_race.sh."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import time

from check_cli import BIN, cli, refresh, require, route_by_name, sql

PSQL = ["bash", "scripts/demo.sh", "sql", "-Aqt"]


def scalar(session, statement):
    print(statement, file=session.stdin, flush=True)
    require(select.select([session.stdout], [], [], 5)[0], "lock controller timed out")
    return int(session.stdout.readline())


def waiter(session, blocker, mode="RowExclusiveLock"):
    # pg_locks identifies the session's table lock. pg_blocking_pids also
    # sees row waits that PostgreSQL represents as transaction ID waits.
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        pid = scalar(session, f"""
            SELECT coalesce(min(pid), 0) FROM pg_locks
            WHERE relation='replica.orders'::regclass AND mode='{mode}'
              AND {blocker}=ANY(pg_blocking_pids(pid));""")
        if pid:
            return pid
        time.sleep(.02)
    raise RuntimeError(f"no {mode} session blocked by {blocker}")


def overlap(path, current):
    with ExitStack() as stack:
        def start(*args):
            process = stack.enter_context(subprocess.Popen(
                args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
            stack.callback(process.kill)
            return process

        # A forced page upserts 7 before 42. Stall it at 42 with 7 locked.
        gate = start(*PSQL)
        owner = scalar(gate, """
            BEGIN;
            SET LOCAL idle_in_transaction_session_timeout='40s';
            SELECT pg_backend_pid() FROM replica.orders WHERE id=42 FOR UPDATE;""")
        hub = start(BIN, "run", path, "--once")
        publisher = waiter(gate, owner)
        if current:
            # The Hub has already read 7. Commit a new source value before
            # the legacy writer copies it and before the Hub checks its work.
            require(sql("UPDATE public.orders SET amount=-amount WHERE id=7 RETURNING amount") == "-1550",
                    "the source did not advance")
        legacy = start(*PSQL, "-c", """
            UPDATE replica.orders SET amount=-amount WHERE id=7 RETURNING amount""")
        writer = waiter(gate, publisher)

        # This fixture-only lock queues behind the writers and ahead of the
        # Hub's fresh SELECT. Without it, readback can win the race.
        barrier = start(*PSQL, "-c", """
            BEGIN; LOCK TABLE replica.orders IN ACCESS EXCLUSIVE MODE; COMMIT""")
        waiter(gate, writer, "AccessExclusiveLock")
        gate.communicate("COMMIT;\n", timeout=5)
        changed, _ = legacy.communicate(timeout=10)
        require(gate.returncode == legacy.returncode == barrier.wait(timeout=10) == 0
                and int(changed) < 0, "legacy writer did not see the Hub replacement")
        hub.communicate(timeout=10)
        require(hub.returncode == 0, "disputed shared readback must not hold or fail the Hub")


def exercise(root):
    path = root / "coexist.json"
    route = dict(id="copy", sink="postgres", mode="shared", deletes="preserve",
                 readback="always", readback_hold_after=3,
                 target="replica.orders", url_env="PG_TARGET_URL")
    table = dict(name="public.orders", columns=dict(status="text", day="date", amount="int"),
                 routes=[route])
    path.write_text(json.dumps(dict(
        source=dict(type="postgres", url_env="SOURCE_URL"), tables=[table],
        hub=dict(state_dir=str(root / "state"), timeout_ms=30000, read_calls_per_second=100))))
    cli("run", path, "--init", "--once")
    forced = disputed = healed = 0
    for i in range(4):
        current = i == 3
        job = f"overlap_{i}"
        # Drift both 7 and 42 so compare-before-write Refresh writes both and stalls on 42.
        sql("UPDATE replica.orders SET amount=0 WHERE id IN (7, 42)")
        refresh(path, job, "--whole-table")
        overlap(path, current)
        forced += 1
        status = route_by_name(cli("status", path), "copy")
        receipt = cli("status", path, "--job", job)
        still_overwritten = sql("SELECT amount<0 FROM replica.orders WHERE id=7") == "t"
        matched_primary = sql("""
            SELECT p IS NOT DISTINCT FROM r FROM public.orders p
            JOIN replica.orders r USING(id) WHERE p.id=7""") == "t"
        require(status["held_reason"] is None and not status["uncertain_active"]
                and status["in_flight_keys"] == 0
                and status["disputed_items"] >= forced
                and receipt["disputed"]
                and receipt["visible_ms"] is None
                and (
                    (still_overwritten and (status["dirty_keys"] >= 1 or status["waiting_keys"] >= 1 or status["recover_active"]))
                    or matched_primary
                ),
                f"overwrite did not leave a non-blocking disputed readback: status={status} receipt={receipt}")
        disputed += 1
        if current:
            require(matched_primary,
                    "legacy write did not match the new primary row")

        # Unrelated key 42 replicates without recover --isolated, while key 7
        # self-heals via dirty-key recovery and clears readback_streak once interference stops.
        tag = "shipped" if current else f"step_{i}"
        sql(f"UPDATE public.orders SET status='{tag}' WHERE id=42")
        result = cli("run", path, "--once")
        after = route_by_name(result, "copy")
        settled_receipt = cli("status", path, "--job", job)
        require(result["healthy"] and after["held_reason"] is None and not after["uncertain_active"]
                and not after["recover_active"] and after["waiting_keys"] == 0
                and after["dirty_keys"] == 0 and after["readback_streak"] == 0
                and settled_receipt["id"] == receipt["id"]
                and settled_receipt["disputed"]
                and settled_receipt["visible_ms"] is None
                and sql(f"SELECT status='{tag}' FROM replica.orders WHERE id=42") == "t"
                and sql("""
                    SELECT NOT EXISTS (TABLE public.orders EXCEPT TABLE replica.orders)
                       AND (SELECT count(*) FROM replica.orders) =
                           (SELECT count(*)+1 FROM public.orders)
                       AND EXISTS (SELECT FROM replica.orders WHERE id=999
                                   AND status='orphan' AND amount=0 AND day IS NULL)""") == "t",
                "next pass failed to replicate unrelated key 42, self-heal key 7, preserve extra or clear streak")
        healed += 1
    print(json.dumps(dict(drill="coexist_race", schedule="forced_before_readback",
                          forced_overlaps=forced, held=0, disputed=disputed,
                          self_healed=healed, matched_primary_on_last=True,
                          unrelated_order_replicated=True)))


if __name__ == "__main__":
    require(os.environ.get("ZCDC_FIXTURE", "").startswith("coexist_"),
            "use bash scripts/coexist_race.sh")
    with tempfile.TemporaryDirectory(dir=".local") as directory:
        exercise(Path(directory))
