# Market Heartbeat Experiment V5

> **HISTORICAL EXPERIMENT (2026-11-11).** Recorded on the pre-V6 shadow pipeline in September 2026 and never closed: its pending validation will not be completed. Kept as evidence; it is not a current runbook. Current state: [`../CURRENT_STATE.md`](../CURRENT_STATE.md).

Status: IMPLEMENTED / TEST VALIDATION PENDING / LIVE NOT ACTIVATED

## Discovery

Prewatch Scheduler V4 was activated at:

~~~text
2026-09-22T16:41:09.513915Z
~~~

The first market-watch pass succeeded, but the Wallet Intelligence process did not complete its first campaign cycle for more than thirty minutes.

Evidence:

~~~text
post-start targeted market attempts:
  startup successes: 5
  later attempts:     0

campaign_state.json:
  still contained the previous stopped_at_utc
  no new completed cycle persisted

wallet-intelligence.log:
  no completed-cycle JSON emitted after restart
~~~

The campaign emits its runtime JSON and persists final cycle state only after campaign.cycle() returns. Therefore the V4 scheduler was not receiving regular service opportunities.

## Root cause

The market scheduler was coupled to the outer Wallet Intelligence campaign loop:

~~~text
market acquisition
  -> seed wallet RPC polling
  -> transaction fetch/decode
  -> lineage polling
  -> reconciliation/outcomes
  -> cycle returns
  -> poll sleep
  -> market acquisition again
~~~

`--poll-seconds 10` is only the sleep after the whole cycle completes.

The live profile permits:

~~~text
discovery_limit = 100
discovery_pages = 10
rpc_min_interval = 1.5s
~~~

and the Solana RPC client permits a 30-second request timeout with two retries. A high-activity wallet can therefore keep the campaign inside one bounded but very long RPC sweep while market watches receive no service.

## V5 change

V5 keeps a single-threaded, single-process writer model.

No new thread and no second SQLite writer are introduced.

`CycleCachedRpcV1` receives a progress callback. The callback is invoked before and after Solana RPC calls. Wallet Intelligence uses that callback to service targeted market watches when at least a bounded heartbeat interval has elapsed.

For the current 60-second market cadence:

~~~text
market heartbeat = 15 seconds
~~~

The heartbeat is derived as:

~~~text
max(1, min(15, cadence_seconds // 4))
~~~

This means a long wallet/lineage sweep can continue while due market work is serviced between bounded RPC calls.

## Preserved invariants

V5 does not change:

- market cadence;
- market-watch duration;
- active-watch cap;
- max attempts per market pass;
- GMGN provider pacing;
- prewatch limit;
- prewatch lookback/duration;
- V4 deadline-adaptive scheduler selection;
- fusion policy;
- outcome semantics;
- risk/execution behavior.

## Important limitation

A single blocking RPC call can still delay the heartbeat until that bounded call returns. With the current RPC timeout/retry policy, V5 reduces campaign-level starvation but does not make RPC I/O preemptible.

## Attribution

V4 alone is recorded as mechanism-inconclusive because the scheduler did not receive repeated service opportunities under the long campaign cycle.

V5 is a separate orchestration experiment:

~~~text
V4 = which due watch gets a slot?
V5 = ensure the scheduler gets regular opportunities to allocate slots
~~~

V5 requires targeted and full regression validation, followed by a controlled runtime restart and a fresh live cutoff.
