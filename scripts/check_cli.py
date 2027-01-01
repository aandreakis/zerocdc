"""Live ZeroCDC CLI commands and administration, on scripts/live.sh cli's private tables."""
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time

BIN = "target/release/zerocdc"


def require(ok, description):
    if not ok:
        raise RuntimeError(description)


def cli(*args, ok=True, env=None):
    p = subprocess.run([BIN, *args], capture_output=True, text=True, timeout=45, env=env)
    if ok is None:
        require(p.returncode in (0, 1),
                f"unexpected exit {p.returncode} on {args[0]}: {(p.stderr or p.stdout)[:500]}")
    else:
        require((p.returncode == 0) == ok,
                f"unexpected exit {p.returncode} on {args[0]}: {(p.stderr or p.stdout)[:500]}")
    return json.loads(p.stdout or p.stderr)


def sql(statement):
    return subprocess.check_output(
        ["bash", "scripts/demo.sh", "sql", "-Aqt", "-c", statement], text=True
    ).strip()


def route_by_name(snap, name):
    matches = [r for r in snap["routes"] if r["name"] == name]
    require(len(matches) == 1, f"missing route {name} in {snap}")
    return matches[0]


def table_by_name(snap, name):
    matches = [t for t in snap["tables"] if t["name"] == name]
    require(len(matches) == 1, f"missing table {name} in {snap}")
    return matches[0]


def config(root, name, join=False, limit=2, empty=False, timer=None, extra_cols=None,
           copy_cols=None, report_cols=None):
    copy = dict(id="copy", sink="postgres", url_env="PG_TARGET_URL",
                target="replica.orders", deletes="mirror",
                removal_limit=limit, allow_empty=empty)
    if timer:
        copy["force_refresh_every"] = timer
    if copy_cols is not None:
        copy["columns"] = copy_cols
    routes = [copy]
    if join:
        rep = dict(id="report", sink="postgres", url_env="PG_TARGET_URL",
                   target="replica.reporting", deletes="preserve")
        if report_cols is not None:
            rep["columns"] = report_cols
        routes.append(rep)
    cols = dict(status="text", day="date", amount="int")
    if extra_cols:
        cols.update(extra_cols)
    table = dict(name="public.orders", columns=cols, routes=routes)
    hub = dict(page_rows=1, state_dir=str(root / "state"), read_calls_per_second=2,
               bytes_per_second=1000000)
    path = root / name
    path.write_text(json.dumps(dict(hub=hub, tables=[table],
                                    source=dict(type="postgres", url_env="SOURCE_URL"))))
    return path


def refresh(path, job, *scope, route="copy", **kw):
    return cli("refresh", "public.orders", "--config", path, "--route", route, "--id", job,
               *scope, **kw)


def lost_reply(root, path):
    # Verify offline refresh requires a live owner.sock, and live refresh --id is single-step idempotent.
    offline = cli("refresh", "public.orders", "--config", path, "--route", "copy",
                  "--id", "offline-fail", "--key", "7", ok=False)
    require(offline["error"] == "unavailable", f"expected unavailable offline refresh: {offline}")

    owner = subprocess.Popen([BIN, "run", path], stdout=subprocess.DEVNULL)
    try:
        until = time.monotonic() + 12
        while time.monotonic() < until:
            if (root / "state" / "owner.sock").exists():
                break
            time.sleep(0.025)
        else:
            raise RuntimeError("missed live daemon startup for idempotent refresh")
        first = refresh(path, "idem-job", "--key", "7")
        require(first["status"] == "accepted" and first["new_work"], f"expected accepted: {first}")
        before = cli("status", path, "--job", "idem-job")
        again = refresh(path, "idem-job", "--key", "7")
        require(again["status"] == "recognized" and not again["new_work"]
                and before == cli("status", path, "--job", "idem-job"),
                "duplicate refresh id mutated existing job")
        conflict = refresh(path, "idem-job", "--key", "8", ok=False)
        require(conflict["error"] == "scope_denied", f"expected conflict error: {conflict}")
    finally:
        owner.terminate()
        owner.wait(timeout=5)
    print(json.dumps({"drill": "lost_reply", "idempotent_attach": True, "conflict_rejected": True}), flush=True)


def preserve_policy(root):
    path = config(root, "preserve.json")
    data = json.loads(path.read_text())
    data["hub"].update(page_rows=8, read_calls_per_second=100)
    data["tables"][0]["routes"] = [dict(
        id="copy", sink="postgres", target="replica.orders", url_env="PG_TARGET_URL",
        deletes="preserve", force_refresh_every="1s")]
    path.write_text(json.dumps(data))
    cli("check", path)
    cli("plan", path)
    cli("run", path, "--init", "--once")
    sql("""INSERT INTO replica.orders VALUES (333, 'extra', 0, NULL);
           UPDATE replica.orders SET amount=-3 WHERE id=7""")
    time.sleep(1.1)
    cli("run", path, "--once")
    route = route_by_name(cli("status", path), "copy")
    require(route["in_flight_keys"] == 0 and route["held_reason"] is None, route)
    require(sql("SELECT amount FROM replica.orders WHERE id=7") == "99"
            and sql("SELECT status FROM replica.orders WHERE id=333") == "extra",
            "scheduled work disagrees with preserve policy")
    print(json.dumps({"drill": "preserve_policy", "live": "repaired", "extra": "preserved"}), flush=True)
    interrupted_attempt(path)


def interrupted_attempt(path):
    # Stall a real write on a server lock, SIGKILL the Hub mid-flight, then verify recovery.
    sql("UPDATE public.orders SET amount=101 WHERE id=7")
    with subprocess.Popen(["bash", "scripts/demo.sh", "sql", "-Aqt"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as holder:
        try:
            print("""BEGIN;
                  SET LOCAL idle_in_transaction_session_timeout='30s';
                  LOCK TABLE replica.orders IN SHARE MODE;
                  SELECT pg_backend_pid();""", file=holder.stdin, flush=True)
            require(select.select([holder.stdout], [], [], 8)[0], "missing lock owner")
            pid = int(holder.stdout.readline())
            process = subprocess.Popen([BIN, "run", path, "--once"], stdout=subprocess.DEVNULL)
            try:
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    if sql(f"""SELECT EXISTS(SELECT FROM pg_stat_activity
                              WHERE usename='publisher' AND {pid}=ANY(pg_blocking_pids(pid)))""") == "t":
                        break
                    time.sleep(.05)
                else:
                    raise RuntimeError("no blocked publisher")
            finally:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
            before = route_by_name(cli("status", path), "copy")
            require(before["in_flight_keys"] >= 1,
                    f"lost in-flight batch after owner crash: {before}")
        finally:
            holder.stdin.close()
            holder.wait(timeout=10)
        require(holder.returncode == 0, "lock holder did not finish")
    after = route_by_name(cli("run", path, "--once"), "copy")
    require(after["in_flight_keys"] == 0 and after["uncertain_active"]
            and sql("SELECT amount FROM replica.orders WHERE id=7") == "101",
            f"ambiguous delivery lost on restart: {after}")
    print(json.dumps({"drill": "interrupted_attempt", "in_flight_keys": 1,
                      "reader": "exact", "uncertain_active": True}), flush=True)


def source_timeout(root):
    """Time out a real read, reconnect, then deliver one change to two readers."""
    path = config(root, "source_timeout.json", join=True, limit=20)
    data = json.loads(path.read_text())
    data["hub"].update(page_rows=8, read_calls_per_second=100, interval_ms=300, timeout_ms=1000)
    path.write_text(json.dumps(data))
    before = cli("run", path, "--init", "--once")
    published = [route_by_name(before, r)["visible_items"] for r in ("copy", "report")]
    owner = subprocess.Popen([BIN, "run", path], stdout=subprocess.DEVNULL)

    def wait_for(test, healthy=True):
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            require(owner.poll() is None, "timeout stopped continuous Follow")
            check = subprocess.run([BIN, "status", path], capture_output=True, text=True, timeout=5)
            status = json.loads(check.stdout)
            if status["healthy"] == healthy and test(status):
                return status
            time.sleep(.05)
        raise RuntimeError("source timeout drill missed the expected transition")

    try:
        old = table_by_name(before, "public.orders")["generation"]
        wait_for(lambda s: table_by_name(s, "public.orders")["generation"] > old)
        with subprocess.Popen(["bash", "scripts/demo.sh", "sql", "-Aqt"], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, text=True) as lock:
            print("""BEGIN;
                  SET LOCAL idle_in_transaction_session_timeout='20s';
                  LOCK TABLE public.orders IN ACCESS EXCLUSIVE MODE;
                  SELECT 1;""", file=lock.stdin, flush=True)
            require(select.select([lock.stdout], [], [], 5)[0] and lock.stdout.readline().strip() == "1",
                    "missing source lock")
            time.sleep(1.5)
            lock.communicate("COMMIT;\n", timeout=5)
            require(lock.returncode == 0, "source lock did not finish")
        resumed = wait_for(lambda s: table_by_name(s, "public.orders")["generation"] > old + 1
                           and not table_by_name(s, "public.orders")["cursor_active"])
        require(all(r["held_reason"] is None and not r["recover_active"] for r in resumed["routes"]),
                f"failed observation invented hold or recovery: {resumed}")
        require([route_by_name(resumed, r)["visible_items"] for r in ("copy", "report")] == published,
                "reconnect resent an unchanged image")
        sql("UPDATE public.orders SET amount=103 WHERE id=7")
        wait_for(lambda s: [route_by_name(s, r)["visible_items"] for r in ("copy", "report")] == [n + 1 for n in published])
        require(sql("""SELECT a.amount=103 AND b.amount=103
                    FROM replica.orders a JOIN replica.reporting b USING(id) WHERE id=7""") == "t",
                "later update missing from a reader")
    finally:
        owner.terminate()
        require(owner.wait(timeout=5) == 0, "source timeout owner did not stop cleanly")
    print(json.dumps({"drill": "source_timeout", "unnecessary_publications": 0,
                      "after_reconnect": [1, 1]}), flush=True)


def with_owner(root, path, fn):
    owner = subprocess.Popen([BIN, "run", path], stdout=subprocess.DEVNULL)
    try:
        until = time.monotonic() + 12
        while time.monotonic() < until:
            if (root / "state" / "owner.sock").exists():
                break
            time.sleep(0.025)
        else:
            raise RuntimeError("missed live daemon startup")
        return fn()
    finally:
        owner.terminate()
        owner.wait(timeout=8)


def exercise(root):
    sql("INSERT INTO public.orders SELECT k,'draft',1,NULL FROM generate_series(11,14) k")
    initial = config(root, "first.json")
    joined = config(root, "joined.json", join=True)
    cli("check", initial)
    sql("REVOKE DELETE ON replica.orders FROM publisher")
    missing = cli("plan", initial, ok=False)
    require(missing["error"] == "held" and "DELETE" in missing["message"],
            f"unclear mirror permission: {missing}")
    sql("GRANT DELETE ON replica.orders TO publisher")

    owner = subprocess.Popen([BIN, "run", initial, "--init"], stdout=subprocess.PIPE, text=True)
    try:
        until = time.monotonic() + 12
        while time.monotonic() < until:
            if (root / "state" / "hints.sock").exists():
                result = cli("status", initial)
                if table_by_name(result, "public.orders")["cursor_active"] or route_by_name(result, "copy")["visible_items"] >= 1:
                    break
            time.sleep(0.025)
        else:
            raise RuntimeError("missed live daemon startup")
        require(cli("run", initial, "--once", ok=False)["error"] == "held", "duplicate owner")
        hint_res = cli("hint", "public.orders", "--config", initial, "--key", "7")
        require(hint_res["submitted"] and hint_res["best_effort"], hint_res)
        cli("reload", joined)
        until = time.monotonic() + 12
        while time.monotonic() < until:
            snap = cli("status", joined)
            if any(r["name"] == "report" and r["copied_ms"] for r in snap["routes"]):
                break
            time.sleep(0.05)
        else:
            raise RuntimeError("reload did not enroll report route")
    finally:
        owner.terminate()
        owner.wait(timeout=8)

    sql("UPDATE public.orders SET amount=amount+1 WHERE id IN (-2,42)")
    result = cli("run", joined, "--once")
    require(all(r["copied_ms"] for r in result["routes"]), "missed enrollment")
    require(sql("""SELECT count(*) FROM (
         (TABLE public.orders EXCEPT TABLE replica.reporting)
          UNION ALL (TABLE replica.reporting EXCEPT TABLE public.orders)) d""") == "0",
            "incomplete joined table")
    print(json.dumps({"drill": "join_and_reload", "owner": "exclusive", "fresh_cut": "exact"}), flush=True)

    # Per-route column change invalidates only the changed route, leaving its sibling intact.
    copy_before = route_by_name(cli("status", joined), "copy")
    narrowed = config(root, "narrowed.json", join=True, report_cols=["status", "amount"])
    plan_diff = cli("plan", narrowed)
    actions = {e["route"]: e["action"] for e in plan_diff["entries"] if e.get("route")}
    require(actions.get("report") == "invalidate" and actions.get("copy") == "keep",
            f"per-route invalidation leaked to sibling: {plan_diff}")
    cli("run", narrowed, "--once")
    after_narrow = cli("status", narrowed)
    require(route_by_name(after_narrow, "copy")["copied_ms"] == copy_before["copied_ms"],
            "sibling route copied_ms reset on unrelated route column change")
    print(json.dumps({"drill": "per_route_invalidation", "invalidated": ["report"], "sibling_untouched": True}), flush=True)

    # Drop report route cleanly without disturbing copy.
    cli("route", "drop", joined, "--route", "report")
    after_drop = cli("status", initial)
    require([r["name"] for r in after_drop["routes"]] == ["copy"], f"route drop failed: {after_drop}")
    print(json.dumps({"drill": "route_drop", "remaining": ["copy"]}), flush=True)

    # Re-enroll report and verify sibling fault isolation.
    cli("run", joined, "--once")
    with_owner(root, joined, lambda: refresh(joined, "both", "--route", "report", "--key", "7"))
    sql("REVOKE INSERT ON replica.reporting FROM publisher; UPDATE public.orders SET amount=9000 WHERE id=7")
    held = cli("run", joined, "--once", ok=False)
    require(route_by_name(held, "report")["held_reason"] is not None
            and sql("SELECT amount FROM replica.orders WHERE id=7") == "9000",
            f"unhealthy reporting blocked healthy copy: {held}")
    sql("GRANT INSERT ON replica.reporting TO publisher")
    cli("recover", joined, "--route", "report")
    cli("run", joined, "--once")
    require(sql("SELECT amount FROM replica.reporting WHERE id=7") == "9000", "unrecovered report")
    print(json.dumps({"drill": "sibling_grant", "healthy": "updated", "held": "recovered"}), flush=True)

    # Range refresh + removal allowance exhaustion + renew-allowance recovery.
    data = json.loads(joined.read_text())
    data["hub"].update(page_rows=8, read_calls_per_second=100)
    joined.write_text(json.dumps(data))
    sql("INSERT INTO replica.orders SELECT n,'extra',0,NULL FROM generate_series(101,104) n")
    def submit_and_wait_hold(cfg_path, job_name, *scope):
        refresh(cfg_path, job_name, *scope)
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            snap = cli("status", cfg_path, ok=None)
            if route_by_name(snap, "copy")["held_reason"] is not None:
                return snap
            time.sleep(0.05)
        raise RuntimeError(f"copy route did not hold on {job_name}")

    with_owner(root, joined, lambda: submit_and_wait_hold(joined, "extras", "--range", "101", "104"))
    waiting = cli("status", joined, "--job", "extras")
    require(waiting["stage"] != "Complete", f"unreported allowance hold: {waiting}")
    widened = root / "renewed.json"
    data["tables"][0]["routes"][0]["removal_limit"] = 10
    widened.write_text(json.dumps(data))
    cli("recover", widened, "--route", "copy", "--renew-allowance")
    cli("run", widened, "--once")
    done = cli("status", widened, "--job", "extras")
    require(done["stage"] == "Complete" and done["visible_ms"] is not None
            and sql("SELECT count(*) FROM replica.orders WHERE id>=101") == "0",
            f"recovery incomplete: {done}")
    print(json.dumps({"drill": "renew_held_scope", "original": 2, "new": 10,
                      "batch": 4, "same_request": True, "remaining": 0}), flush=True)

    def check_idempotent():
        retry = refresh(widened, "extras", "--range", "101", "104")
        require(retry["status"] == "recognized" and not retry["new_work"]
                and cli("status", widened, "--job", "extras") == done,
                "idempotent attach changed a completed job")
        conflict = refresh(widened, "extras", "--range", "101", "105", ok=False)
        require(conflict["error"] == "scope_denied", f"expected scope conflict: {conflict}")

    with_owner(root, widened, check_idempotent)
    print(json.dumps({"drill": "retry_completed", "new_work": False}), flush=True)

    # Empty-source guard hold prevents mirror wipe without allow_empty.
    sql("DELETE FROM public.orders")
    with_owner(root, widened, lambda: submit_and_wait_hold(widened, "empty", "--key", "7"))
    require(sql("SELECT count(*) FROM replica.orders") == "7", "empty hold failed")
    confirmed = root / "confirmed.json"
    data["tables"][0]["routes"][0].update(removal_limit=20, allow_empty=True)
    confirmed.write_text(json.dumps(data))
    cli("recover", confirmed, "--route", "copy", "--renew-allowance")
    cli("run", confirmed, "--once")
    require(sql("SELECT count(*) FROM replica.orders") == "0"
            and sql("SELECT count(*) FROM replica.reporting") == "7", "wrong empty coverage")
    print(json.dumps({"drill": "guarded_empty", "mirror": 0, "preserved": 7}), flush=True)

    sql("INSERT INTO public.orders VALUES (7,'paid',99,NULL),(8,'shipped',44,NULL)")
    timer = config(root, "timer.json", join=True, limit=20, empty=True, timer="1s")
    time.sleep(1.1)
    cli("run", timer, "--once")
    require(sql("SELECT count(*) FROM replica.orders") == "2", "one-shot timer did not drain")
    print(json.dumps({"drill": "short_timer", "returned": True, "rows": 2}), flush=True)

    lost_reply(root, timer)
    with tempfile.TemporaryDirectory(dir=".local") as temp:
        preserve_policy(Path(os.path.relpath(temp)))
    with tempfile.TemporaryDirectory(dir=".local") as temp:
        source_timeout(Path(os.path.relpath(temp)))


if __name__ == "__main__":
    require(os.environ.get("ZCDC_FIXTURE") == "live_cli", "use bash scripts/live.sh cli")
    with tempfile.TemporaryDirectory(dir=".local") as directory:
        exercise(Path(os.path.relpath(directory)))
