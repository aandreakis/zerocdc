"""One bounded study on a private cluster with fixed order and resource envelopes."""
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import time

# Rows, field width, seconds under load and minimum start separation in ms.
SHAPES = ((2048, 1024, 10, 200), (16384, 2048, 18, 1500))
SNAP = ("Snapshot", 256, 100)
HUB = ("Zerocdc", 256, 100)
LARGE = ("Zerocdc", 4096, 100)


# Alternate the leading member and use a distinct, paired stream in each block.
PRELUDE = {2048: 4, 16384: 6}
BINARY = "target/release/compare"
INPUTS = ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
          "crates/zerocdc/Cargo.toml", "crates/zerocdc-bench/Cargo.toml",
          "docker/compose.yaml", "docker/init.sql", "scripts/compare.sh", "scripts/demo.sh",
          "scripts/scale.py", "scripts/visibility.py", "scripts/run_revision.py",
          "examples/orders.yaml",
          "fixtures/readonly/seed.json", "fixtures/readonly/silent.json", "fixtures/readonly/coverage.json")


def digest(data):
    canonical = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


def file_hash(name):
    with open(name, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inputs():
    names = set(INPUTS) | {str(path) for path in Path("crates").rglob("*.rs")}
    return {name: file_hash(name) for name in sorted(names)}


def environment():
    # Never serialize a system report, a hostname, an environment variable or a compiler path.
    def output(*command):
        return subprocess.check_output(command, text=True).strip()

    def version(raw):
        match = re.match(r"(?:rustc |cargo |v)?([0-9]+\.[0-9]+(?:\.[0-9]+)?)", raw)
        if not match:
            raise ValueError("missing numeric version")
        return match[1]

    if sys.platform == "darwin":
        release = platform.mac_ver()[0]
        memory = int(output("sysctl", "-n", "hw.memsize"))
    else:
        release = platform.release()
        memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    host = dict(system=platform.system(), release=version(release), arch=platform.machine(),
                cpus=os.cpu_count(), memory_bytes=memory, python=version(platform.python_version()),
                rustc=version(output("rustc", "--version")), cargo=version(output("cargo", "--version")),
                compose=version(output("docker", "compose", "version", "--short")))
    # Include the four fields already emitted by compare.sh in each trial's checksum.
    cpus, memory, arch, engine = output("docker", "info", "--format",
                                       "{{.NCPU}} {{.MemTotal}} {{.Architecture}} {{.ServerVersion}}").split()
    return host, dict(docker_cpus=int(cpus), docker_memory_bytes=int(memory),
                      docker_arch=arch, docker_version=engine)


def schedule(group):
    if group in ("warm", "warm-smoke"):
        for rows, width, seconds, interval in SHAPES:
            if group == "warm-smoke" and rows != 2048:
                return
            small = rows == 2048
            arm = HUB if small else ("Zerocdc", 4096, 1000)
            for inside in ((False,) if small else (False, True)):
                for rep in range(1, 5):
                    for method in ((SNAP, arm) if rep % 2 else (arm, SNAP)):
                        if group == "warm-smoke":
                            yield rows, width, 2, 200, True, rep, method
                        else:
                            yield rows, width, seconds, 0 if small else interval, inside, rep, method
                    if group == "warm-smoke":
                        return
        return
    for rows, width, seconds, interval in SHAPES:
        if group == "smoke":
            yield rows, width, 1, 200, False, 1, SNAP
            yield rows, width, 2, 200, True, 1, HUB
            yield rows, width, 1, 0, False, 1, LARGE
            return
        if group == "profile":
            # Vary page size, then vary only byte pacing at each extreme.
            for arm in (SNAP, HUB, ("Zerocdc", 1024, 100), LARGE,
                        ("Zerocdc", 4096, 1000), ("Zerocdc", 256, 1000)):
                yield rows, width, (6 if rows == 2048 else 10), 0, False, 1, arm
        elif group in ("paired", "spaced", "relaxed"):
            if group == "relaxed":
                spacing = (interval,) if rows == 2048 else (interval, 2000)
                cases = [(pace, inside, 3) for pace in spacing for inside in (False, True)]
            elif group == "spaced":
                if rows != 16384:
                    continue
                cases = [(2000, False, 3), (2000, True, 3)]
            else:
                cases = [(0, False, 2), (interval, False, 3), (interval, True, 3)]
            for pace, inside, repeats in cases:
                arms = [SNAP, HUB, LARGE]
                if group == "relaxed":
                    arms = [SNAP, ("Zerocdc", 256, 1000), ("Zerocdc", 4096, 1000)]
                for rep in range(1, repeats + 1):
                    for arm in arms:
                        yield rows, width, seconds, pace, inside, rep, arm
                    arms = (arms[1:] + arms[:1]) if pace else list(reversed(arms))
        else:
            raise ValueError("unknown visibility study")


def arguments(group, case):
    rows, width, seconds, pace, inside, rep, (mode, page, meter) = case
    argv = [BINARY, "--study", "--modes", mode.lower(),
            "--rates", "1000", "--seconds", str(seconds), "--rows", str(rows),
            "--width", str(width), "--page-rows", str(page), "--interval-ms", str(pace),
            "--meter-mb", str(meter)]
    if group in ("warm", "warm-smoke"):
        argv.extend(["--warmup-seconds", str(PRELUDE[rows]), "--stream", str(rep)])
    if inside:
        argv.append("--inside")
    return argv


def main(group):
    from run_revision import provenance
    from scale import emit, sql

    cluster = None
    revision = provenance()
    build = revision.copy()
    attest = group in ("warm", "warm-smoke")
    if attest:
        host, docker = environment()
        build.update(inputs=inputs(), binary_sha256=file_hash(BINARY), environment=host)
    for case in schedule(group):
        rows, _, _, pace, inside, rep, (mode, page, meter) = case
        print(f"visibility rows={rows} pace={pace} inside={inside} block={rep} page={page} MB/s={meter}",
              file=sys.stderr, flush=True)
        argv = arguments(group, case)
        start = datetime.now(UTC)
        tick = time.monotonic_ns()
        raw = subprocess.check_output(argv, text=True)
        duration_us = (time.monotonic_ns() - tick) // 1000
        end = datetime.now(UTC)
        settings, result = map(json.loads, raw.splitlines())
        if cluster is None:
            cluster = settings
            setup = dict(phase=group, **build, **cluster, planning=sql("SHOW pg_stat_statements.track_planning"))
            emit(**setup)
        if cluster != settings or result["mode"] != mode or result["repetition"] != 1:
            raise RuntimeError("inconsistent settings or trial identity")
        result["repetition"] = rep
        if attest:
            # All checks run between child processes, outside both measured windows.
            if (provenance() != revision or inputs() != build["inputs"]
                    or file_hash(BINARY) != build["binary_sha256"]):
                raise RuntimeError("visibility build or checkout changed during trials")
            result["provenance"] = dict(**revision, source_sha256=digest(build["inputs"]),
                                        binary_sha256=build["binary_sha256"], argv=argv,
                                        started_utc=start.isoformat(timespec="microseconds"),
                                        finished_utc=end.isoformat(timespec="microseconds"),
                                        duration_us=duration_us)
            result["trial_sha256"] = digest([docker, setup, result])
        emit(**result)


if __name__ == "__main__":
    main(sys.argv[1])
