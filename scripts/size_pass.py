"""Reject impossible pass periods and local budgets before touching a database."""
import argparse
from dataclasses import asdict, dataclass, replace
from fractions import Fraction
import json


@dataclass(frozen=True)
class Scan:
    rows: int
    row_bytes: int
    page_rows: int = 256
    read_calls_per_second: int = 10
    bytes_per_second: int = 8_000_000
    interval_ms: int = 60_000
    max_store_mb: int = 512

    @property
    def pages(self):
        return (self.rows + self.page_rows - 1) // self.page_rows

    def timing(self):
        """One quiet table. Time to last page start, then to next upper query."""
        call = Fraction(1, self.read_calls_per_second)

        def spacing(n):
            # Meter::account charges a JSON array, including brackets and commas.
            return max(call, Fraction(n * (1 + self.row_bytes) + 1, self.bytes_per_second))

        last = self.rows - (self.pages - 1) * self.page_rows
        span = call + (self.pages - 1) * spacing(self.page_rows)
        return span, span + max(spacing(last), Fraction(self.interval_ms, 1000))


def minimum_rate(scan, seconds, field, limit):
    """Least legal integer rate that clears just the ideal timing test."""
    def possible(rate):
        return replace(scan, **{field: rate}).timing()[1] <= seconds

    low, high = 1, limit
    if not possible(high):
        return None
    while low < high:
        mid = (low + high) // 2
        if possible(mid):
            high = mid
        else:
            low = mid + 1
    return low


def screen(scan, within_seconds=None):
    span, cycle = scan.timing()
    db_limit = scan.max_store_mb * 1_048_576 // 3
    images = {"inventory": 32 * scan.rows, "mirror": scan.row_bytes * scan.rows,
              "bounded": 0}
    report = {
        "inputs": asdict(scan),
        "page_calls": scan.pages,
        "logical_calls": 1 + scan.pages,
        "min_projected_bytes": scan.rows * (scan.row_bytes + 1) + scan.pages,
        "min_pass_ms": int(1000 * span),
        "min_start_to_start_ms": int(1000 * cycle),
        "database_upper_bytes": db_limit,
        "min_image_bytes": images,
        "excluded_storage": [mode for mode, size in images.items() if size >= db_limit],
    }
    if within_seconds is not None:
        report.update(
            requested_start_to_start_seconds=within_seconds,
            excluded_by_pacing=cycle > within_seconds,
            min_calls_per_second_at_given_bytes=minimum_rate(
                scan, within_seconds, "read_calls_per_second", 10_000),
            min_bytes_per_second_at_given_calls=minimum_rate(
                scan, within_seconds, "bytes_per_second", 2**64 - 1),
        )
    return report


def between(lo, hi):
    def parse(s):
        n = int(s)
        if not lo <= n <= hi:
            raise argparse.ArgumentTypeError(f"expected {lo}..{hi}")
        return n
    return parse


def main():
    p = argparse.ArgumentParser(description=__doc__, epilog=(
        "Ideal single-table Follow, static nonempty membership and packed pages. "
        "Lower bounds only. Surviving the screen proves neither fit nor freshness."))
    p.add_argument("--rows", type=between(1, 2**64), required=True)
    p.add_argument("--row-bytes", type=between(1, 2**64 - 1), required=True,
                   help="minimum JSON bytes per projected row, excluding array delimiters")
    p.add_argument("--page-rows", type=between(1, 4096), default=Scan.page_rows)
    p.add_argument("--read-calls-per-second", type=between(1, 10_000),
                   default=Scan.read_calls_per_second)
    p.add_argument("--bytes-per-second", type=between(1, 2**64 - 1),
                   default=Scan.bytes_per_second)
    p.add_argument("--interval-ms", type=between(1, 31_536_000_000), default=Scan.interval_ms)
    p.add_argument("--max-store-mb", type=between(16, 16_777_216), default=Scan.max_store_mb)
    p.add_argument("--within-seconds", type=between(1, 2**64 - 1),
                   help="desired time between starts of successive passes")
    args = vars(p.parse_args())
    target = args.pop("within_seconds")
    print(json.dumps(screen(Scan(**args), target), indent=2))


if __name__ == "__main__":
    main()
