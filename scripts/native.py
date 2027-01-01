"""Follow a single MySQL transaction through three independent reader APIs."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

N = 256
TABLE = "demo.orders"
CMD = "target/release/zerocdc"
TIMER = 30
LIMITS = dict(page_rows=32, pending_pages=32, interval_ms=2000, storage="inventory",
              read_calls_per_second=20, bytes_per_second=1_000_000, max_store_mb=32)
SERVICES = ("mysql", "pg", "search", "warehouse")
ROUTES = SERVICES[1:]
IDS = {}


def output(*args):
    return subprocess.check_output(args, text=True, timeout=15).strip()


def emit(**data):
    print(json.dumps(data, sort_keys=True), flush=True)


def connect():
    fixture = os.environ["ZCDC_FIXTURE"]
    if not re.fullmatch("native_[0-9a-f]{12}", fixture):
        raise ValueError("Run bash scripts/native.sh")
    project = Path(f".local/{fixture}-project").read_text().strip()
    if not re.fullmatch("zcdc-[0-9a-f]{12}", project):
        raise ValueError("expected demo allocation")
    for service in SERVICES:
        cid = output("docker", "compose", "-p", project, "-f", "docker/compose.yaml",
                     "--profile", "full", "ps", "--no-trunc", "-q", service)
        if not re.fullmatch("[0-9a-f]{64}", cid) or output(
                "docker", "inspect", "--format",
                '{{index .Config.Labels "com.docker.compose.project"}}', cid) != project:
            raise ValueError("expected private Compose service")
        IDS[service] = cid


def inside(service, *args):
    return output("docker", "exec", IDS[service], *args)


def mysql(statement):
    return inside("mysql", "mysql", "--user=root", "--password=demo", "-BN", "demo",
                  "--execute", statement)


def search(verb, path, data):
    result = json.loads(inside("search", "curl", "-qfsS", "--noproxy", "*", "-X", verb,
                               "http://127.0.0.1:9200/orders_demo/" + path,
                               "-H", "Content-Type: application/json", "-d", json.dumps(data)))
    if result["_shards"]["failed"] or result.get("timed_out") or result.get("terminated_early"):
        raise ValueError("incomplete search response")
    return result


def inject():
    for key in (4, 252, 999):
        response = search("PUT", f"_doc/{key}?refresh=true",
                          dict(id=key, status="packed", amount=key * 10, day="2026-05-02"))
        if response["result"] != ("created" if key == 999 else "updated"):
            raise ValueError("incorrect external write")


def decode_search(hits):
    total = hits["total"]
    docs = hits["hits"]
    if total != dict(value=len(docs), relation="eq"):
        raise ValueError("truncated search")
    for doc in docs:
        value = doc["_source"]
        if str(value["id"]) != doc["_id"] or set(value) != {"id", "status", "amount", "day"}:
            raise ValueError("inconsistent search document")
        yield value["id"], value["status"], value["amount"], value["day"]


def read(service):
    fields = "SELECT id,status,amount,day FROM "
    if service == "search":
        return list(decode_search(search("POST", "_search", {"size": 512, "track_total_hits": True})["hits"]))
    if service == "pg":
        text = inside("pg", "psql", "-XqAt", "-F", "\t", "-U", "postgres", "demo",
                      "-c", fields + "replica.reporting")
    elif service == "warehouse":
        text = inside("warehouse", "clickhouse-client", "--user", "demo", "--password", "demo",
                      "--query", fields + "demo.orders_current FORMAT TabSeparated")
    else:
        text = mysql(fields + "orders")
    return [(int(k), status, int(amount), day) for k, status, amount, day in
            (row.split("\t") for row in text.splitlines())]


def expected(phase, service):
    image = {}
    for k in range(1, N + 17):
        updated = phase != "bootstrap"
        if (not updated and k > N) or (updated and k <= N and k % 16 == 1):
            continue
        paid = updated and k <= N and k % 4 == 0
        image[k] = (k, "paid" if paid else "packed", k * 10 + int(paid), "2026-05-02")
    drift = {"silent": (4, 252, 999), "point": (252, 999)}
    if service == "search":
        for k in drift.get(phase, ()):
            image[k] = (k, "packed", k * 10, "2026-05-02")
    return sorted(image.values())


def digest(rows):
    return hashlib.sha256(json.dumps(sorted(rows), separators=(",", ":")).encode()).hexdigest()


def populate():
    def values(lower, upper):
        return ",".join(f"({k},'packed',{10*k},'2026-05-02')" for k in range(lower, upper))
    mysql("START TRANSACTION; DELETE FROM orders WHERE id IN (-2,7,42); "
          "INSERT INTO orders VALUES " + values(1, N + 1) + "; COMMIT")
    return ("START TRANSACTION; UPDATE orders SET status='paid',amount=amount+1 WHERE MOD(id,4)=0; "
            "DELETE FROM orders WHERE MOD(id,16)=1; INSERT INTO orders VALUES "
            + values(N + 1, N + 17) + "; COMMIT")


def network(service):
    base = "/sys/class/net/eth0/statistics/"
    rx, tx = map(int, inside(service, "cat", base + "rx_bytes", base + "tx_bytes").split())
    return dict(rx=rx, tx=tx)


def each(fn):
    with ThreadPoolExecutor(max_workers=len(SERVICES)) as pool:
        return dict(zip(SERVICES, pool.map(fn, SERVICES), strict=True))


def configuration(root):
    def mirror(name, kind, url, target, **extras):
        return dict(id=name, sink=kind, url_env=url, target=target, owns_target=True,
                    profile="mirror", removal_limit=100, **extras)
    routes = [mirror("pg", "postgres", "PG_TARGET_URL", "replica.reporting"),
              mirror("search", "opensearch", "SEARCH_URL", "orders_demo",
                     force_refresh_every=f"{TIMER}s"),
              mirror("warehouse", "clickhouse", "WAREHOUSE_URL", "demo.orders")]
    cfg = root / "config.json"
    cfg.write_text(json.dumps(dict(
        source=dict(type="mysql", url_env="MYSQL_URL"),
        hub=dict(state_dir=str(root / "state"), **LIMITS),
        tables=[dict(name=TABLE, key="id", columns=dict(status="text", amount="int", day="date"),
                     routes=routes)])))
    return cfg


@contextmanager
def running(config):
    owner = subprocess.Popen([CMD, "run", config, "--init"], stdout=subprocess.DEVNULL)
    try:
        yield owner
    finally:
        if owner.poll() is None:
            owner.terminate()
            try:
                owner.wait(timeout=10)
            except subprocess.TimeoutExpired:
                owner.kill()
                owner.wait()
                raise
        if owner.returncode:
            raise RuntimeError("unexpected Hub exit")


def status(config):
    return json.loads(output(CMD, "status", config))


def idle(config, owner, phase, generation, due, epoch):
    deadline = time.monotonic() + TIMER + 12
    while time.monotonic() < deadline:
        if owner.poll() is not None:
            raise RuntimeError("Hub exited")
        time.sleep(.1)
        if not (config.parent / "state" / "owner.sock").exists():
            continue
        info = status(config)
        table = info["tables"][TABLE]
        routes = {r["route"]: r for r in info["routes"]}
        clock = routes["search"]["timer_due_ms"]
        if not info["healthy"] or any(r["uncertain"] for r in routes.values()):
            raise ValueError(f"unexpected route or source failure during {phase}")
        if phase == "scheduled":
            if clock == due:
                continue
        elif due is not None and clock != due:
            raise ValueError(f"timer overtook {phase}")
        if table["cursor"] or table["generation"] < generation or not table["completed_ms"]:
            continue
        if any(r["pending_pages"] or r["membership_pending"] or r["active"]
               or r["recovery_pending"] or not r["bootstrap_observed_ms"]
               for r in routes.values()):
            continue
        if phase == "scheduled" and not routes["search"]["last_coverage_ms"]:
            continue
        receipt = None
        if phase == "point":
            job, = info["jobs"]
            if not job["visible_ms"]:
                continue
            if job["outcomes"]["search"]["state"] != "covered":
                raise ValueError("point request excluded")
            receipt = dict(request=job["request"], pending=job["pending"],
                           outcomes=job["outcomes"], accepted_ms=job["accepted_ms"]-epoch,
                           visible_ms=job["visible_ms"]-epoch)
        now = time.time_ns() // 1_000_000
        return clock, dict(
            sampled_ms=now-epoch, timer_due_ms=clock-epoch, point_receipt=receipt,
            scans=table["generation"], ordinary_calls=table["read_calls"],
            ordinary_bytes=table["projected_bytes"], store_bytes=info["store_bytes"],
            pass_age_ms=now - table["completed_ms"],
            routes={name: dict(published=r["published_items"], spent=r["removals_charged"],
                               coverage_age_ms=(None if r["last_coverage_ms"] is None
                                                else now - r["last_coverage_ms"]),
                               missed=r["missed_schedules"]) for name, r in routes.items()})
    raise RuntimeError(f"no successful {phase} cut")


def trial(path):
    transaction = populate()
    before = each(network)
    epoch = time.time_ns() // 1_000_000
    start = time.monotonic_ns()
    due = None
    with running(path) as owner:
        for phase in ("bootstrap", "change", "silent", "point", "scheduled"):
            generation = 1
            event_scan = None
            if phase == "change":
                mysql(transaction)
            if phase == "silent":
                inject()
            event = time.monotonic_ns()
            if phase == "point":
                json.loads(output(CMD, "refresh", TABLE, "--config", path, "--route", "search",
                                  "--key", "4", "--id", "stale4"))
            if phase in ("change", "silent"):
                # The endpoint read for the next generation may already be in flight.
                event_scan = status(path)["tables"][TABLE]["generation"]
                generation = event_scan + 3
            due, info = idle(path, owner, phase, generation, due, epoch)
            images = each(read)
            checked = time.monotonic_ns()
            current = next(r for r in status(path)["routes"] if r["route"] == "search")
            confirmed = time.time_ns() // 1_000_000
            if current["timer_due_ms"] != due or confirmed >= due:
                raise ValueError(f"reader queries crossed the timer boundary at {phase}")
            for service, rows in images.items():
                if sorted(rows) != expected(phase, service):
                    raise ValueError(f"incorrect {phase} image at {service}")
            after = each(network)
            traffic = {s: {k: v - before[s][k] for k, v in counts.items()}
                       for s, counts in after.items()}
            emit(phase=phase, elapsed_ms=(checked - start) // 1_000_000,
                 check_ms=(checked - event) // 1_000_000,
                 confirmed_ms=confirmed-epoch, event_scan=event_scan,
                 sha256={s: digest(rows) for s, rows in images.items()},
                 container_bytes=traffic, **info)


def validate(records):
    header, *cuts = records
    phases = ("bootstrap", "change", "silent", "point", "scheduled")
    if (header["phase"], header["timer_s"], header["rows"], header["limits"]) != (
            "setup", TIMER, N, LIMITS) or set(header["images"]) != set(SERVICES):
        raise ValueError("wrong multi-reader configuration")
    if tuple(r["phase"] for r in cuts) != phases:
        raise ValueError("missing native reader cut")
    previous = None
    first_due = cuts[0]["timer_due_ms"]
    if first_due < 1000 * TIMER:
        raise ValueError("premature initial timer")
    results = {}
    for r in cuts:
        phase = r["phase"]
        if r["sha256"] != {s: digest(expected(phase, s)) for s in SERVICES}:
            raise ValueError("incorrect reader image")
        if set(r["routes"]) != set(ROUTES) or set(r["container_bytes"]) != set(SERVICES):
            raise ValueError("incomplete service counters")
        if not (0 <= r["pass_age_ms"] and 0 <= r["check_ms"] <= r["elapsed_ms"]
                and r["scans"] > 0 and r["ordinary_calls"] >= 9 * r["scans"]
                and r["ordinary_bytes"] > 0 and 0 < r["store_bytes"] < 32 * 2**20):
            raise ValueError("inconsistent scan counters")
        if previous and (r["scans"] < previous["scans"] or r["elapsed_ms"] <= previous["elapsed_ms"]):
            raise ValueError("nonmonotone cuts")
        if phase in ("change", "silent"):
            if not previous["scans"] <= r["event_scan"] <= r["scans"] - 3:
                raise ValueError("insufficient fresh passes")
        if not 0 <= r["sampled_ms"] <= r["confirmed_ms"] < r["timer_due_ms"]:
            raise ValueError("oracle outside expected timer window")
        search_age = r["routes"]["search"]["coverage_age_ms"]
        if phase == "scheduled":
            if search_age is None:
                raise ValueError("missing scheduled coverage")
            covered = r["sampled_ms"] - search_age
            started = r["timer_due_ms"] - TIMER * 1000
            if not first_due <= started <= covered or r["elapsed_ms"] < TIMER * 1000:
                raise ValueError("missing scheduled coverage")
        elif r["timer_due_ms"] != first_due:
            raise ValueError("unexpected timer change")
        if phase == "point":
            job = r["point_receipt"]
            request = dict(table=TABLE, id="stale4", routes=["search"], scope=dict(low=4, high=4))
            if (job["request"] != request or job["pending"]
                    or job["outcomes"] != {"search": dict(state="covered", error=None)}
                    or not previous["confirmed_ms"] <= job["accepted_ms"] <= job["visible_ms"] <= r["sampled_ms"]):
                raise ValueError("unexpected point receipt")
        for name in SERVICES:
            counts = r["container_bytes"][name]
            if set(counts) != {"rx", "tx"} or any(
                    n <= 0 or (previous and n < previous["container_bytes"][name][k])
                    for k, n in counts.items()):
                raise ValueError("invalid traffic counters")
        for name, route in r["routes"].items():
            sent, spent = (N, 0) if phase == "bootstrap" else (N + 96, 16)
            if name == "search" and phase in ("point", "scheduled"):
                sent += 1
                if phase == "scheduled":
                    sent += N + 1
                    spent += 1
            if (route["published"], route["spent"], route["missed"]) != (sent, spent, 0):
                raise ValueError("unexpected delivery or skipped timer")
            if route["coverage_age_ms"] is not None and route["coverage_age_ms"] < 0:
                raise ValueError("negative coverage age")
        results[phase] = {k: v for k, v in r.items() if k not in ("phase", "sha256")}
        previous = r
    return results


def main():
    from run_revision import provenance

    connect()
    emit(phase="setup", timer_s=TIMER, rows=N, limits=LIMITS, **provenance(),
         images={s: output("docker", "inspect", "--format", "{{.Config.Image}}", cid)
                 for s, cid in IDS.items()})
    with tempfile.TemporaryDirectory(dir=".local") as root:
        trial(configuration(Path(os.path.relpath(root))))


if __name__ == "__main__":
    main()
