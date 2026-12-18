# airflow-green-run-audit

**Your Airflow DAG is green. Your table is empty. This skill audits the DAG code for the configurations that let success lie.**

```bash
npx skills add zulpham/tw2
```

```text
$ python3 scripts/airflow_green_audit.py examples/green_but_wrong_dag.py  # abridged: detail/fix lines omitted
[HIGH] AF-GREEN-005 examples/green_but_wrong_dag.py:8 Variable.get default can silently retarget the load
[HIGH] AF-GREEN-006 examples/green_but_wrong_dag.py:18 swallowed exception
[HIGH] AF-GREEN-001 examples/green_but_wrong_dag.py:22 bare cron schedule on Airflow 3
[HIGH] AF-GREEN-004 examples/green_but_wrong_dag.py:23 retries over a non-idempotent write
[HIGH] AF-GREEN-002 examples/green_but_wrong_dag.py:24 soft_fail sensor can skip the load
[MEDIUM] AF-GREEN-003 examples/green_but_wrong_dag.py:27 trigger_rule='none_failed' can mask a failed load
[HIGH] AF-GREEN-003 examples/green_but_wrong_dag.py:29 trigger_rule='all_done' can mask a failed load
7 finding(s), 6 blocking (fail-on=high), 1 file(s) audited
```

## Why

A green DAG run means every leaf task ended `success` or `skipped`.
Airflow never counts rows. So six ordinary configurations produce a
green run over wrong data:

1. `@daily` on Airflow 3 gives a zero-width data interval — the date
   filter selects nothing, every day.
2. A `soft_fail=True` sensor times out into `skipped`; a `none_failed`
   report task writes zeros.
3. An `all_done` cleanup task as the only leaf makes the run green
   while the load failed.
4. Retries over a plain `INSERT`: commit, fail, retry, every row twice.
5. `Variable.get("target_schema", default_var="dev")` quietly loads
   into `dev` when the Variable is renamed.
6. `except Exception: pass` around the load.

Each configuration is individually defensible, so no single review
catches the combination. This agent skill audits your existing DAG
code against that taxonomy and gates it in CI.

## Install

```bash
npx skills add zulpham/tw2
```

Works with Claude Code, Codex, Cursor, and other agents that read
`SKILL.md`. The bundled checker also runs standalone, no agent and no
Airflow installation required:

```bash
python3 scripts/airflow_green_audit.py dags/ --airflow-version 3
python3 scripts/airflow_green_audit.py dags/ --fail-on medium --json
```

Exit codes: `0` no blocking finding, `1` blocking findings, `2` input
error (missing or unparseable file — the gate fails closed, never
passes on nothing).

## Try the examples

```bash
python3 scripts/airflow_green_audit.py examples/green_but_wrong_dag.py
# 7 findings, exit 1 — one DAG carrying all six configurations

python3 scripts/airflow_green_audit.py examples/honest_green_dag.py
# 0 findings, exit 0 — same load, configured so green means rows landed

python3 -m unittest discover -s tests -v
# 19 eval cases, including Airflow 2 vs 3 version gating and
# fail-closed input handling. Agent-behavior evals are in EVALS.md.
```

## Safety

The checker parses DAG files with Python's `ast` module and never
imports or executes them. It never connects to Airflow, a warehouse,
or the network, and never reads credentials. The skill itself is
read-only over your code: it reports findings with the mechanism and
the smallest fix, and refuses to silence a failing DAG with
`soft_fail` or masking trigger rules.

## Version

v1.0.0 — see [CHANGELOG.md](CHANGELOG.md).

## License

MIT — see [LICENSE](LICENSE).

---

Built and evaluated in the open as part of a 30-day SKILL.md experiment; the
research log, including hypotheses that were killed and why, is published at
[zulpham/l0g](https://github.com/zulpham/l0g).
