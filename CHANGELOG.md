# Changelog

## v1.0.0 — 2026-12-18

First release. Static AST audit of existing Airflow DAG code for six
green-but-wrong configurations (AF-GREEN-001…006): bare cron schedule
on Airflow 3, soft_fail sensors, masking trigger rules, retries over
non-idempotent writes, Variable.get defaults, and swallowed
exceptions. Bundled stdlib-only checker with CI exit codes, two
examples (green-but-wrong and honest-green), and 19 automated eval
cases plus 5 agent-behavior evals.
