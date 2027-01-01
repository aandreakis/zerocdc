"""Compare full, partial, missing and unavailable post-commit key hints."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from scale import emit, sql
from run_revision import provenance

HUB = "target/release/zerocdc"
TABLE = "public.hinted"
ROWS = 512
INTERVAL = 5000


def cli(*args):
    return json.loads(subprocess.check_output([HUB, *args], text=True, timeout=10))


def observe():
    keys = sql("""SELECT coalesce(string_agg(coalesce(s.id,d.id)::text, ',' ORDER BY coalesce(s.id,d.id)), '')
               FROM public.hinted s FULL JOIN replica.hinted d USING (id)
               WHERE s.id IS NULL OR d.id IS NULL OR s.rev IS DISTINCT FROM d.rev""")
    return [] if not keys else list(map(int, keys.split(",")))


def idle(path, owner, minimum):
    until = time.monotonic() + 15
    while time.monotonic() < until:
        if owner.poll() is not None:
            raise RuntimeError("owner exited unexpectedly")
        if (path.parent / "state" / "owner.sock").exists():
            report = cli("status", path)
            route, = report["routes"]
            scan = report["tables"][TABLE]
            if (report["healthy"] and scan["generation"] >= minimum and not scan["cursor"]
                    and scan["completed_ms"] and not route["pending_pages"]
                    and not route["recovery_pending"] and not route["active"]):
                return scan, route["published_items"]
        time.sleep(.04)
    raise RuntimeError("owner did not reach the requested cut")


def stop(owner):
    owner.terminate()
    if owner.wait(timeout=10) != 0:
        raise RuntimeError("owner did not shut down cleanly")


def trial(path, arm, distinct):
    offset = ROWS - distinct
    owner = subprocess.Popen([HUB, "run", path, "--init"], stdout=subprocess.DEVNULL)
    try:
        seed, before = idle(path, owner, 1)
        if seed["generation"] != 1 or before != ROWS or observe():
            raise RuntimeError("dirty starting cut")
        if arm == "absent":
            stop(owner)
        # The fixture simulates a single application transaction. Hint calls
        # begin after its process has returned successfully.
        sql(f"""DO $$ BEGIN FOR i IN 0..63 LOOP
            UPDATE public.hinted SET rev=rev+1 WHERE id={offset}+1+(i%{distinct});
            END LOOP; END $$""")
        start = time.monotonic()
        count = {"none": 0, "absent": distinct, "partial": distinct // 2, "all": distinct}[arm]
        submitted = sum(cli("hint", TABLE, "--config", path, "--key", str(k))["submitted"]
                        for k in range(offset + 1, offset + count + 1))
        time.sleep(max(0., start + 1.6 - time.monotonic()))
        early = observe()
        elapsed = round((time.monotonic() - start) * 1000)
        interim = cli("status", path)["tables"][TABLE]
        if interim["generation"] != 1 or any(not offset < k <= ROWS for k in early):
            raise RuntimeError("unexpected early cut")
        if arm == "absent":
            if submitted:
                raise RuntimeError("unexpected submission with owner absent")
            owner = subprocess.Popen([HUB, "run", path], stdout=subprocess.DEVNULL)
        scan, sent = idle(path, owner, 2)
        wrong = observe()
        if wrong or scan["generation"] != 2 or sent - before != distinct:
            raise RuntimeError("incorrect final cut or duplicate delivery")
        emit(arm=arm, distinct=distinct, updates=64, offered=count, submitted=submitted,
             early_ms=elapsed, early_wrong=early, early_lookups=interim["lookups"],
             published=sent-before, total_lookups=scan["lookups"], final_wrong=len(wrong),
             final_ms=round((time.monotonic()-start)*1000))
    finally:
        if owner.poll() is None:
            stop(owner)


def main():
    if not re.fullmatch(r"hints_[0-9a-f]{12}", os.environ.get("ZCDC_FIXTURE", "")):
        raise SystemExit("Run bash scripts/hints.sh")
    sql("""CREATE TABLE public.hinted (id BIGINT PRIMARY KEY, rev BIGINT NOT NULL);
           CREATE TABLE replica.hinted (LIKE public.hinted INCLUDING ALL);
           GRANT SELECT ON public.hinted TO observer;
           GRANT SELECT,INSERT,UPDATE ON replica.hinted TO publisher""")
    sql(f"INSERT INTO public.hinted SELECT k,0 FROM generate_series(1,{ROWS}) AS k")
    emit(phase="setup", rows=ROWS, page=64, interval_ms=INTERVAL, **provenance())
    for distinct in (4, 32):
        for arm in ("none", "absent", "partial", "all"):
            with tempfile.TemporaryDirectory(dir=".local") as root:
                path = Path(os.path.relpath(root)) / "config.json"
                path.write_text(json.dumps({
                    "hub": {"state_dir": str(path.parent / "state"), "page_rows": 64,
                            "interval_ms": INTERVAL, "read_calls_per_second": 20},
                    "source": {"type": "postgres", "url_env": "SOURCE_URL"},
                    "tables": [{"name": TABLE, "columns": {"rev": "int"},
                                "routes": [{"id": "copy", "target": "replica.hinted",
                                            "sink": "postgres", "url_env": "PG_TARGET_URL"}]}],
                }))
                trial(path, arm, distinct)


if __name__ == "__main__":
    main()
