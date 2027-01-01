"""Run via bash scripts/handoff.sh. Only the fixture operator uses admin SQL."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def sql(statement, *, app=False, denied=False):
    args = ["bash", "scripts/demo.sh", "sql", "-Aqt", "-v", "VERBOSITY=verbose"]
    if app:
        args += ["-c", r"\connect demo legacy_app"]
    p = subprocess.run([*args, "-c", statement], text=True, capture_output=True, timeout=30)
    if denied:
        require(p.returncode != 0 and "42501:" in p.stderr, "expected permission denial")
        print("PostgreSQL rejected the legacy write (42501).")
    else:
        require(p.returncode == 0, p.stderr)
    return p.stdout.strip()


def cli(*args, held=False):
    print("$ target/debug/zerocdc", *args)
    p = subprocess.run(["target/debug/zerocdc", *args], capture_output=True, text=True, timeout=60)
    require(p.returncode == int(held), p.stderr or p.stdout)
    return json.loads(p.stdout or p.stderr)


def route_by_name(snap, name):
    matches = [r for r in snap["routes"] if r["name"] == name]
    require(len(matches) == 1, f"missing route {name} in {snap}")
    return matches[0]


def check_readers():
    differences = sql("""
        (TABLE public.orders EXCEPT TABLE replica.reporting) UNION ALL
        (TABLE replica.reporting EXCEPT TABLE public.orders) UNION ALL
        (TABLE public.orders EXCEPT TABLE replica.orders) UNION ALL
        (TABLE replica.orders EXCEPT TABLE public.orders)
    """)
    require(not differences, f"unexpected SQL differences: {differences}")
    print("Both readers match the settled source in both directions.")


def with_owner(root, cfg_path, fn):
    owner = subprocess.Popen(["target/debug/zerocdc", "run", cfg_path], stdout=subprocess.DEVNULL)
    try:
        while not (root / "state" / "owner.sock").exists():
            require(owner.poll() is None, "daemon exited before owner.sock appeared")
            time.sleep(0.025)
        return fn()
    finally:
        owner.terminate()
        owner.wait(timeout=8)


def exercise(root):
    report = dict(id="report", target="replica.reporting",
                  deletes="preserve", sink="postgres", url_env="PG_TARGET_URL")
    routes = [report]

    # All files share one Hub state directory.
    def save(name):
        path = root / (name + ".json")
        table = dict(name="public.orders", columns=dict(status="text", amount="int", day="date"),
                     routes=routes)
        path.write_text(json.dumps(dict(source=dict(type="postgres", url_env="SOURCE_URL"),
                                        hub=dict(state_dir=str(root / "state")),
                                        tables=[table]), indent=2))
        return path

    print("\nStart with a report the application still writes.")
    sql("""
        CREATE ROLE legacy_app LOGIN;
        GRANT SELECT, UPDATE, DELETE ON public.orders TO legacy_app;
        GRANT USAGE ON SCHEMA replica TO legacy_app;
        GRANT SELECT, UPDATE ON replica.reporting TO legacy_app;
        INSERT INTO replica.reporting TABLE public.orders;
    """)
    initial = save("shared")
    cli("plan", initial)
    cli("run", initial, "--init", "--once")

    print("\nJoin a dedicated mirror. Its first pass removes the fixture orphan.")
    copy = dict(id="copy", target="replica.orders", deletes="mirror",
                removal_limit=1, sink="postgres", url_env="PG_TARGET_URL")
    routes.append(copy)
    joined = save("joined")
    cli("plan", joined)
    cli("run", joined, "--once")
    check_readers()

    print("\nVerify the app has no write access to the dedicated copy.")
    sql("UPDATE replica.orders SET status='late' WHERE id=7", app=True, denied=True)

    print("\nWhile the Hub is stopped, each application write commits separately.")
    paid = "UPDATE replica.reporting SET status='paid' WHERE id=7 RETURNING status"
    sql("UPDATE public.orders SET status='paid' WHERE id=7", app=True)
    require(sql(paid, app=True) == "paid", "first report write failed")
    sql("UPDATE public.orders SET status='shipped' WHERE id=7", app=True)
    shipped = "UPDATE replica.reporting SET status='shipped' WHERE id=7 RETURNING status"
    require(sql(shipped, app=True) == "shipped", "second report write failed")
    cli("run", joined, "--once")
    check_readers()

    print("\nAn old paid retry lands after shipped. Follow sees no source change.")
    sql(paid, app=True)
    cli("run", joined, "--once")
    values = sql("""SELECT s.status, r.status, c.status FROM public.orders s
                    JOIN replica.reporting r USING (id) JOIN replica.orders c USING (id)
                    WHERE s.id=7""")
    print("source|report|copy", values)
    require(values == "shipped|paid|shipped", "expected persistent report drift")
    receipt = with_owner(
        root,
        joined,
        lambda: cli("refresh", "public.orders", "--config", joined, "--route", "report",
                    "--key", "7", "--id", "repair", "--wait-ms", "30000"),
    )
    require(receipt["stage"] == "Complete" and receipt["visible_ms"] is not None, receipt)
    check_readers()

    print("\nEvery old session has exited. Revoke report writes and enable mirror deletes.")
    sql("REVOKE UPDATE ON replica.reporting FROM legacy_app")
    sql(paid, app=True, denied=True)
    report.update(deletes="mirror", removal_limit=10)
    both = save("mirror-both")
    cli("plan", both)
    cli("run", both, "--once")
    sql(paid, app=True, denied=True)
    check_readers()

    print("\nThe app can still delete at the source. The copy spent its allowance.")
    sql("DELETE FROM public.orders WHERE id=42", app=True)

    def trigger_removal_hold():
        cli("refresh", "public.orders", "--config", both, "--route", "copy",
            "--key", "42", "--id", "removal")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            snap = cli("status", both, held=True)
            if route_by_name(snap, "copy")["held_reason"] is not None:
                return snap
            time.sleep(0.05)
        raise RuntimeError("copy route did not hold after removal_limit exhaustion")

    snap = with_owner(root, both, trigger_removal_hold)
    copy_state = route_by_name(snap, "copy")
    require(
        copy_state["held_reason"] is not None
        and ("removal" in copy_state["held_reason"] or "allowance" in copy_state["held_reason"]),
        copy_state,
    )
    print(copy_state["held_reason"])
    counts = sql("""SELECT (SELECT count(*) FROM public.orders WHERE id=42),
                           (SELECT count(*) FROM replica.reporting WHERE id=42),
                           (SELECT count(*) FROM replica.orders WHERE id=42)""")
    require(counts == "0|0|1", f"expected only the copy to retain the row, got {counts}")

    print("\nRenew only the copy allowance after checking the missing key.")
    copy.update(removal_limit=2)
    renewed = save("renewed")
    cli("recover", renewed, "--route", "copy", "--renew-allowance")
    cli("run", renewed, "--once")
    done = cli("status", renewed, "--job", "removal")
    require(done["stage"] == "Complete" and done["visible_ms"] is not None, done)
    check_readers()


if __name__ == "__main__":
    require(re.fullmatch(r"handoff_[0-9a-f]{12}", os.environ.get("ZCDC_FIXTURE", "")),
            "use bash scripts/handoff.sh")
    with tempfile.TemporaryDirectory(dir=".local") as directory:
        exercise(Path(directory))
