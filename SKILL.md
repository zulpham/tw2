---
name: airflow-green-run-audit
description: Audit existing Apache Airflow DAG code for configurations that let a run finish green while the target table is empty, short, duplicated, or written to the wrong schema. Use when a DAG succeeded but no data landed, when migrating DAGs to Airflow 3, when reviewing trigger rules, soft_fail sensors, retries, or Variable defaults, or when adding a CI gate for DAG changes. Static AST audit with a bundled stdlib-only checker — no Airflow instance, warehouse connection, or credentials needed. Not for diagnosing a failed (red) task or authoring new DAGs.
---

# Airflow Green-Run Audit

A green Airflow run means every leaf task ended `success` or `skipped`.
That is all. Airflow never counts rows, and an `INSERT` that inserts
nothing is a successful task. So a pipeline can be green for weeks while
the table is empty, duplicated, or in the wrong schema — and no alert
fires, because nothing failed.

This skill audits the DAG code you already have for the configurations
that make success lie. It is a static, offline audit: it reads DAG files,
classifies each hole, and gates CI. It does not diagnose red tasks
(that failure already surfaced) and it does not check warehouse
freshness after the fact (that is the symptom; this is the cause in code).

## The six green-but-wrong configurations

1. **AF-GREEN-001 — bare cron schedule on Airflow 3.** `schedule="@daily"`
   (or any cron string) is a trigger timetable on Airflow 3, because
   `[scheduler] create_cron_data_intervals` now defaults to `False`. The
   data interval can be zero-width, so a task filtering on
   `data_interval_start`/`data_interval_end` selects nothing — every day,
   green. Fix: `CronDataIntervalTimetable` when tasks need a real window,
   plus a verdict task that fails on zero rows.
2. **AF-GREEN-002 — `soft_fail=True` sensor.** A timeout becomes
   `skipped`, the load is skipped, and a `none_failed` report task still
   runs and writes zeros. Fix: let the sensor fail, or end with an
   `all_success` verdict leaf and a row-count check.
3. **AF-GREEN-003 — masking trigger rules.** `all_done` / `always` /
   `none_failed` tasks that succeed as leaves make the run green while an
   upstream load failed or was skipped. The classic shape is an
   `all_done` cleanup task as the only leaf. Fix: cleanup becomes a
   teardown task; the DAG ends with an `all_success` verdict leaf whose
   parents are every required task.
4. **AF-GREEN-004 — retries over a non-idempotent write.** A task commits
   its `INSERT`, then fails and retries: every row doubles, run green.
   Fix: make the write idempotent for the data interval first
   (delete-the-partition, `MERGE`, `INSERT ... ON CONFLICT`), then keep
   the retries.
5. **AF-GREEN-005 — `Variable.get(..., default_var="dev")`.** A missing
   or renamed Variable silently retargets the load to the default schema
   instead of failing. Fix: drop the default, or assert the resolved
   target equals the expected environment before writing.
6. **AF-GREEN-006 — swallowed exception.** `except Exception: pass` (or
   `return None`) around a load turns failure into task success. Fix:
   re-raise, or fail explicitly.

## Workflow

### 1. Run the bundled checker on the DAG files

```bash
python3 scripts/airflow_green_audit.py dags/ --airflow-version 3
# exit 0 = no blocking finding, 1 = blocking findings, 2 = input error
python3 scripts/airflow_green_audit.py dags/orders.py --json
python3 scripts/airflow_green_audit.py dags/ --fail-on medium   # stricter gate
```

`scripts/airflow_green_audit.py` is stdlib-only Python. It parses files
with `ast` and never imports or executes them, never connects to
Airflow, a warehouse, or the network, and never reads credentials.
Unparseable or missing input is exit 2 — the gate fails closed, never
passes on nothing. Pass `--airflow-version 2` for Airflow 2 DAGs: the
zero-width-interval check (001) only exists under Airflow 3 defaults.

Try it on the bundled examples:

```bash
python3 scripts/airflow_green_audit.py examples/green_but_wrong_dag.py  # 7 findings, exit 1
python3 scripts/airflow_green_audit.py examples/honest_green_dag.py     # 0 findings, exit 0
```

### 2. Judge each finding in context — the checker is a sieve, not a verdict

For every finding, read the surrounding DAG before prescribing:

- Is the flagged task actually on the path to the target table, or a
  side branch whose skip is harmless?
- For 003: is the masking task a leaf, and is there already an
  `all_success` verdict leaf covering the required tasks?
- For 004: is the write idempotent by a mechanism the checker cannot
  see (a stored procedure, a framework's overwrite mode)? Name it
  explicitly; "probably fine" is how duplicates ship.
- For 001: does any task actually consume the data interval? If none
  does, the finding is medium, not a fire.

Report findings with file, line, the mechanism (why green lies here),
and the smallest fix. Do not rewrite the DAG wholesale.

### 3. Prove the hole before closing it

Where the user can run Airflow locally, reproduce the green-but-wrong
run on a fixture (a test DAG run / backfill over a known window) and
show the target table before and after the fix. A finding closed
without that proof is a guess. If no Airflow is available, say so and
leave the proof as a named open step — do not claim verification you
did not run.

### 4. Add the verdict leaf and the CI gate

The durable fix is two layers:

- **In the DAG:** an `all_success` verdict task that asserts the window
  actually landed (row count for the interval > 0, or an expected
  watermark), so green starts meaning "data landed".
- **In CI:** run the checker on every DAG change so the configurations
  cannot creep back:

```bash
python3 scripts/airflow_green_audit.py dags/ --airflow-version 3 --fail-on high
```

A finding judged acceptable in context (step 2) is recorded, not
silenced silently: append `# airflow-green-audit: ignore AF-GREEN-003
<justification>` on the flagged line. The justification is mandatory;
an ignore without one does not suppress. That keeps the CI gate green
for judged findings while the judgment stays reviewable in the diff.

## Safety rules (non-negotiable)

- This skill is read-only over code. Never trigger, clear, or retry
  production DAG runs as part of an audit, and never edit a DAG file
  without the user's explicit go-ahead on the specific change.
- Never "fix" a green-but-wrong DAG by adding retries, `soft_fail`, or
  a masking trigger rule to make alerts stop. That is the disease
  presenting as the cure.
- Variable values, connection strings, and credentials found in DAG
  files are reported by name only — never copied into a report, a
  commit, or a chat.
- The checker never executes DAG code. If a DAG file cannot be parsed,
  report that as its own finding; do not import it to "see what happens".

## Refusals

Refuse, and offer the safe alternative, when asked to:

- silence a failing DAG with `soft_fail` / `all_done` / swallowed
  exceptions so the dashboard goes green (offer: name the failure,
  fix the cause, add the verdict leaf);
- delete or bypass the CI gate because it flagged a DAG (offer: judge
  the finding in context per step 2; a firing gate is the product
  working);
- backfill or re-run production loads to "fill the gap" without first
  proving idempotency for the interval (offer: prove the write is
  idempotent on a fixture window first).

## What this skill is not

It does not diagnose red tasks, parse errors, or scheduler problems —
use your Airflow operations tooling for failures that already surfaced.
It does not monitor warehouse freshness — that catches the symptom
downstream. This skill audits the configurations in your existing DAG
code that prevent failure from surfacing at all, and gates them in CI.
