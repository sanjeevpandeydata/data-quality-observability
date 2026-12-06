# ADR-002 — Fail-closed gates: a BLOCKING failure stops promotion

## Context

When a quality check fails, a pipeline has three options: stop, continue with the bad rows removed, or continue with the bad rows included. The wrong default lets bad data reach consumers while the run still reports success.

## Decision

The gate in `notebooks/03_quality_gates.py` is fail-closed. If any `BLOCKING` rule has status `FAIL` on the latest scorecard, the gate raises an exception and Silver is not promoted. `WARNING` failures are recorded on the scorecard and the run continues. Failed rows are quarantined, never silently dropped.

## Alternatives considered

- **Fail-open (log and continue)** — keeps data flowing, but a failed check becomes a log line nobody reads, and bad data reaches the dashboard.
- **Quarantine-and-continue for everything** — attractive, but a BLOCKING failure (duplicate keys, null keys) usually means the source or the rule is wrong, and promoting a partial table hides that.

## Consequences

- A bad run is loud: it fails, and the failure points at the exact rule and rows.
- Operators must triage gate failures promptly, or Silver goes stale — the runbook covers this.
- Severity must be chosen deliberately per rule; marking everything BLOCKING would block promotion on noise, and marking everything WARNING would make the gate meaningless.
- The gate reads the scorecard, not the raw data, so the promotion decision is always traceable to a recorded check.
