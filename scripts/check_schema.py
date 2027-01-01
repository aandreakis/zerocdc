"""Validate the ZeroCDC editor schema and examples."""
from copy import deepcopy
import json
from pathlib import Path

from jsonschema import Draft202012Validator
import yaml


def load(name):
    return yaml.safe_load(Path("examples", name + ".yaml").read_text())


def main():
    schema = json.loads(Path("examples/zerocdc.schema.json").read_text())
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    examples = sorted(Path("examples").glob("*.yaml"))
    if not examples:
        raise ValueError("no examples")
    stems = {path.stem for path in examples}
    for required in ("etcd", "http-api", "mysql", "orders",
                     "preserve", "search", "two-routes", "warehouse"):
        if required not in stems:
            raise ValueError(f"missing example {required}.yaml")
    for path in examples:
        validator.validate(load(path.stem))

    preserve = load("preserve")
    orders = load("orders")
    search = load("search")

    # Optional fields: omitted hub, dedicated hint budget, uuid key, extended types, hyphenated OS index.
    minimal = deepcopy(preserve)
    del minimal["hub"]
    validator.validate(minimal)

    enriched = deepcopy(search)
    enriched["source"]["allow_replica"] = True
    enriched["source"]["ca_cert"] = "/etc/ssl/custom-ca.pem"
    enriched["source"]["allow_insecure"] = True
    enriched["hub"]["hint_read_calls_per_second"] = 50
    enriched["tables"][0]["key_kind"] = "uuid"
    enriched["tables"][0]["columns"].update(ts="timestamp", ref="uuid", price="decimal", meta="json", flag="bool")
    enriched["tables"][0]["read_calls_per_second"] = 5
    enriched["tables"][0]["bytes_per_second"] = 1_000_000
    enriched["tables"][0]["routes"][0].update(
        target="orders-v2-search",
        ca_cert="/etc/ssl/custom-ca.pem",
        allow_insecure=True,
        columns=["amount", "status"],
        pending_keys=512,
        flush_every_ms=250,
        force_refresh_every="500ms",
        readback="always",
        readback_hold_after=5,
    )
    validator.validate(enriched)

    invalid = []

    # Reject unknown hub keys.
    for key, value in (("storage", "inventory"), ("storage", "image"), ("pending_pages", 8), ("unknown", True)):
        candidate = deepcopy(preserve)
        candidate["hub"][key] = value
        invalid.append(candidate)

    # Reject unknown route keys.
    for key, value in (("profile", "coexist"), ("owns_target", True), ("floor_table", "replica.floor"),
                       ("floor_limit", 100), ("follow_every", 2), ("pending_pages", 4), ("revisit_cap", 256),
                       ("mode", "shared"), ("mode", "exclusive"), ("control_table", "replica.managed_route"),
                       ("dirty_cap", 1024)):
        candidate = deepcopy(preserve)
        candidate["tables"][0]["routes"][0][key] = value
        invalid.append(candidate)

    # Reject invalid hub limits.
    for key, value in (("page_rows", 0), ("page_rows", 4097), ("max_store_mb", 0),
                       ("max_jobs", 0), ("max_jobs", 10001), ("read_calls_per_second", 0),
                       ("read_calls_per_second", 10001), ("hint_read_calls_per_second", 0),
                       ("bytes_per_second", 0), ("timeout_ms", 0), ("interval_ms", 0)):
        candidate = deepcopy(preserve)
        candidate["hub"][key] = value
        invalid.append(candidate)

    # Reject invalid preserve/mirror route settings.
    for key, value in (("removal_limit", 1), ("allow_empty", True),
                       ("force_refresh_every", "0s"), ("force_refresh_every", "05m"),
                       ("force_refresh_every", "5w"), ("columns", []), ("columns", ["amount", "amount"]),
                       ("pending_keys", 0),
                       ("readback_hold_after", 0), ("readback_hold_after", 101)):
        candidate = deepcopy(preserve)
        candidate["tables"][0]["routes"][0][key] = value
        invalid.append(candidate)

    # Mirror requires positive removal_limit.
    bad_mirror = deepcopy(orders)
    del bad_mirror["tables"][0]["routes"][0]["removal_limit"]
    invalid.append(bad_mirror)
    bad_mirror_zero = deepcopy(orders)
    bad_mirror_zero["tables"][0]["routes"][0]["removal_limit"] = 0
    invalid.append(bad_mirror_zero)

    # Non-sink adapters and bad OpenSearch index names.
    for bad_sink in ("etcd", "http"):
        candidate = deepcopy(preserve)
        candidate["tables"][0]["routes"][0]["sink"] = bad_sink
        invalid.append(candidate)

    bad_os = deepcopy(search)
    bad_os["tables"][0]["routes"][0]["target"] = "-leading-dash"
    invalid.append(bad_os)

    # Invalid source env and SQL table names.
    bad_env = deepcopy(preserve)
    bad_env["source"]["url_env"] = "1BAD"
    invalid.append(bad_env)
    bad_tbl = deepcopy(preserve)
    bad_tbl["tables"][0]["name"] = "unqualified"
    invalid.append(bad_tbl)

    for i, candidate in enumerate(invalid):
        if validator.is_valid(candidate):
            raise ValueError(f"invalid editor example {i} accepted")
    print(f"Schema checked against {len(examples)} examples and {len(invalid)} negative cases")


if __name__ == "__main__":
    main()
