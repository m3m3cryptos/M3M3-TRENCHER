# Market Watch Queue Diagnostic V1

Status: IMPLEMENTED / TEST VALIDATION PENDING / LIVE VALIDATION PENDING

## Purpose

Provide a read-only snapshot of Targeted Market Watch scheduler pressure without
parsing runtime logs or mutating the live watch database.

The diagnostic combines:

- current active/due watch state;
- deterministic scheduler selection using the existing scheduler code;
- current deferred canonical and pretrade counts;
- oldest-due age per lane;
- recent attempt status;
- recent due-to-attempt lag;
- lane reconstruction at the time of each historical attempt;
- bounded samples of current overdue work and recent late attempts.

## Safety

The source SQLite database is opened in URI read-only mode and
`PRAGMA query_only` is enabled.

No watch is registered, renewed, expired, selected for execution, or mutated.
The scheduler selection function is used only over in-memory reconstructed
contracts.

## CLI

~~~text
python -m m3m3.market_watch.queue_diagnostic_v1
~~~

Useful options:

~~~text
--recent-window-seconds 1800
--max-attempts-per-cycle 10
--sample-limit 10
--compact
~~~

The default database is the prospective wallet-intelligence targeted-watch
database.

## Interpretation

`due_lag_seconds` is:

~~~text
attempted_at_utc - due_at_utc
~~~

Positive values mean the scheduler serviced the tick late.

Recent attempt lane is reconstructed from the latest trigger that had been
registered at or before the attempt. This avoids retroactively classifying an
old discovery attempt as canonical after the asset is later promoted by a real
trade.

Current queue metrics are a point-in-time snapshot. Recent lag metrics cover the
configured trailing time window and should be used together with the V3
trade-anchored coverage diagnostic.
