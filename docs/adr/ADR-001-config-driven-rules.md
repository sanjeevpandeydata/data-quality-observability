# ADR-001 — Config-driven rules, not hardcoded checks

## Context

Quality checks are usually written as ad-hoc SQL or Python scattered through pipeline notebooks. Every new check means editing pipeline code, and nobody can list what is actually being checked without reading every notebook.

## Decision

Rules are declared in `config/rules.json` with `rule_name`, `table_name`, `rule_type`, `column`, `parameters`, and `severity`. The rule engine in `notebooks/02_rule_engine.py` reads the config and runs every rule. Adding a rule is a config entry; no pipeline code changes.

## Alternatives considered

- **Hardcoded checks in each notebook** — simple to start, but checks drift apart, duplicate, and cannot be listed or audited in one place.
- **A separate quality tool with its own language** — more features, but another system to run and another syntax for the team to learn, for checks that PySpark already expresses well.

## Consequences

- Rules are auditable: the config file is the complete list of what is checked.
- Rule definitions are versioned with the repo, so a change to a check is a reviewed change.
- The engine must validate the config at load and fail clearly on an unknown `rule_type` or a missing field, because a silently ignored rule is worse than no rule.
- Very complex checks still need the `EXPRESSION` rule type, which carries raw SQL — the escape hatch is explicit and visible in config.
