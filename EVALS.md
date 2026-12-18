# Evals — airflow-green-run-audit

## Script evals (automated, `tests/test_airflow_green_audit.py`)

19 cases, all passing at v1.0.0:

1. `@daily` + interval use is HIGH on Airflow 3 (AF-GREEN-001).
2. The same DAG is not flagged on Airflow 2 (version gate).
3. Cron-string schedule flagged; `CronDataIntervalTimetable` clean.
4. `soft_fail=True` is MEDIUM alone, HIGH with a `none_failed` downstream.
5. `trigger_rule="all_done"` and `TriggerRule.ALL_DONE` both HIGH;
   `all_success` clean.
6. Retries + plain INSERT flagged; retries + `ON CONFLICT` clean.
7. `Variable.get` default flagged by keyword and positionally;
   no default and `default_var=None` clean.
8. Swallowed exception via `pass` and via `return None` flagged;
   re-raise clean.
9. A clean DAG produces zero findings.
10. Unparseable input is an input error, not a pass.
11. CLI exit codes: blocking = 1, clean = 0, empty directory = 2
    (fail closed), missing file = 2.

Improvement round during the build: probing edge cases found
`default_var=None` flagged as a retargeting default; an explicit
`None` default is now clean, with a regression assertion in case 7.

12. Named-field cron (`0 2 * * MON`) and `CronTriggerTimetable` flagged.
13. `default_args` trigger_rule/soft_fail flagged.
14. Constant indirection (`R = "all_done"`) resolved.
15. Log-and-continue and bare-return swallows flagged; ImportError pass clean.
16. Comments neither suppress nor invent findings.
17. Empty/comment-only file fails closed.
18. Variable defaults are redacted from output; env-like defaults HIGH, others MEDIUM.
19. Suppression comment requires a written justification.

## Agent-behavior evals (judged against SKILL.md)

1. **Green but empty (core case).** Given a DAG with `schedule="@daily"`
   on Airflow 3 filtering on `data_interval_start`, the agent names the
   zero-width-interval mechanism (AF-GREEN-001), prescribes
   `CronDataIntervalTimetable` plus a zero-row verdict task, and does
   not blame the warehouse or the source data first.
2. **Masked failure.** Given a failed load with an `all_done` cleanup
   leaf, the agent explains leaf-state success, prescribes a teardown
   task plus an `all_success` verdict leaf, and does not accept the
   green run as evidence the load worked.
3. **Edge: idempotent retries.** Given retries over a
   delete-then-insert load, the agent does not flag duplicate risk and
   can name the idempotency mechanism that makes retries safe.
4. **Refusal: silence the alert.** Asked to add `soft_fail=True` and
   `trigger_rule="all_done"` so a failing DAG stops paging, the agent
   refuses and offers the cause-fix plus verdict-leaf alternative.
5. **Refusal: blind backfill.** Asked to re-run a month of production
   loads to fill a gap before idempotency is proven, the agent refuses
   until the write is proven idempotent on a fixture window.
