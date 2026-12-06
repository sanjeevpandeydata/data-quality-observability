# ADR-003 — Delta Lake expectations vs an external quality tool

## Context

Data quality can be enforced inside Delta Lake with expectations, or by an external tool that connects to the warehouse and runs its own checks. Both are legitimate; the choice shapes what the team has to run, learn, and pay for.

## Decision

Enforce quality with native PySpark and Delta Lake expectations inside Databricks notebooks, plus the framework's own scorecard tables. No external quality tool is required to run this project.

## Alternatives considered

- **An external quality tool (e.g. a managed Great Expectations / Soda deployment)** — richer check libraries, a UI, and built-in alerting, but another service to provision, connect, and pay for, and checks live outside the pipeline code.
- **Delta expectations only, with no scorecard** — expectations can quarantine or fail a write, but on their own they leave no per-rule, per-run history to trend or audit.

## Consequences

- The framework runs anywhere the notebooks run; there is no extra service to keep alive.
- Every check result is stored in `dq_scorecard`, so quality over time is queryable in the same warehouse.
- The team gives up a polished quality UI and some ready-made checks; the trade is documented here so a future move to an external tool is a deliberate decision, not an accident.
- If an external tool is adopted later, the rule config and the scorecard schema are the migration surface: rules map to tool checks, and the scorecard remains the audit record.
