# Hand off PostgreSQL readers one at a time

An orders application still writes its own report. Add a dedicated mirrored copy, repair stale report drift with targeted Refresh, then retire the report writer and enable mirror deletes. ZeroCDC needs **no source-log access**. PostgreSQL keeps writing its ordinary crash-recovery log.

Run from the repository root with Rust via rustup, Bash, Python and Docker Compose.

```sh
bash scripts/handoff.sh
```

The [walkthrough](walkthrough.py) prints the public CLI commands and fails on an unexpected result. It uses a separate disposable PostgreSQL stack with both reader tables in the same database. The launcher tears down that stack on exit. Each `run --once` exits before the next step. The temporary configuration files share a single state directory.

## Watch the readers

- **Join the copy.** Start the existing `report` with `deletes: preserve`. Append `copy` with `deletes: mirror`, preview with `plan` and resume without `--init`. Only this dedicated copy can remove extras. Its first pass removes the fixture orphan, and PostgreSQL rejects writes to `copy` from the application login.
- **Replay a stale write.** The application commits `paid` and then `shipped` while the Hub is stopped. After Follow catches up, a delayed `paid` retry overwrites the report. The next Follow sees unchanged source data. Look for `shipped|paid|shipped` in source, report and copy order. A Refresh for just the report key restores `shipped`.
- **Retire the report writer.** Each application session has already finished. The operator revokes its sole report write grant and retries the old update to check that PostgreSQL rejects it. The application keeps its source grants. Switch `report` to `deletes: mirror` with `removal_limit: 10`, preview with `plan`, and run `run --once`.
- **Inspect the hold.** A source deletion reaches the report. The copy retains the row because its earlier orphan removal spent its allowance. The script submits a targeted `refresh` to a live Hub (`owner.sock`), checks the key in SQL, verifies the held route and pending job, then runs `recover --route copy --renew-allowance`. Renewal resets `spent`. Check that the original job completes and that SQL `EXCEPT` finds no differences in either direction for either reader.

The fixture uses a separate local login for the application. Every route uses the same unified single-batch-in-flight sink delivery path with per-row `outbox.uncertain` retry verification and direct dirty-key recovery. Grant `deletes: mirror` only when the entire target belongs to the source.
