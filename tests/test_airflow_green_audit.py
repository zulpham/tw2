import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from airflow_green_audit import audit_source, main  # noqa: E402


def codes(src, version=3):
    findings, err = audit_source(src, "dag.py", version)
    assert err is None, err
    return [(f["code"], f["severity"]) for f in findings]


class AuditCases(unittest.TestCase):
    def test_daily_with_interval_is_high_on_airflow3(self):
        src = 'DAG("d", schedule="@daily")\nx = "{{ data_interval_start }}"\n'
        self.assertIn(("AF-GREEN-001", "high"), codes(src))

    def test_daily_not_flagged_on_airflow2(self):
        src = 'DAG("d", schedule="@daily")\nx = "{{ data_interval_start }}"\n'
        self.assertNotIn("AF-GREEN-001", [c for c, _ in codes(src, version=2)])

    def test_cron_string_flagged_timetable_not(self):
        self.assertIn("AF-GREEN-001", [c for c, _ in codes('DAG("d", schedule="0 2 * * *")')])
        src = 'DAG("d", timetable=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"))'
        self.assertEqual(codes(src), [])

    def test_soft_fail_escalates_with_none_failed(self):
        self.assertIn(("AF-GREEN-002", "medium"), codes("S(soft_fail=True)"))
        src = 'S(soft_fail=True)\nT(trigger_rule="none_failed")'
        self.assertIn(("AF-GREEN-002", "high"), codes(src))

    def test_all_done_string_and_enum(self):
        self.assertIn(("AF-GREEN-003", "high"), codes('T(trigger_rule="all_done")'))
        self.assertIn(("AF-GREEN-003", "high"), codes("T(trigger_rule=TriggerRule.ALL_DONE)"))
        self.assertEqual(codes('T(trigger_rule="all_success")'), [])

    def test_retries_plain_insert_flagged_idempotent_not(self):
        src = 'DAG("d", default_args={"retries": 2})\nsql = "INSERT INTO t SELECT 1"'
        self.assertIn(("AF-GREEN-004", "high"), codes(src))
        src2 = src + '\nsql2 = "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"'
        self.assertNotIn("AF-GREEN-004", [c for c, _ in codes(src2)])

    def test_variable_default_keyword_and_positional(self):
        self.assertIn(("AF-GREEN-005", "high"),
                      codes('Variable.get("target_schema", default_var="dev")'))
        self.assertIn(("AF-GREEN-005", "high"), codes('Variable.get("target_schema", "dev")'))
        self.assertEqual(codes('Variable.get("target_schema")'), [])
        self.assertEqual(codes('Variable.get("target_schema", default_var=None)'), [])

    def test_swallowed_exception_pass_and_return_none(self):
        self.assertIn(("AF-GREEN-006", "high"),
                      codes("try:\n    f()\nexcept Exception:\n    pass\n"))
        self.assertIn(("AF-GREEN-006", "high"),
                      codes("def g():\n    try:\n        f()\n    except Exception:\n        return None\n"))
        self.assertEqual(codes("try:\n    f()\nexcept Exception:\n    raise\n"), [])

    def test_clean_dag_passes(self):
        src = ('DAG("d", timetable=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"))\n'
               'T(trigger_rule="all_success", retries=2)\n'
               'sql = "DELETE FROM t WHERE d=1"\n')
        self.assertEqual(codes(src), [])

    def test_unparseable_is_input_error_not_pass(self):
        findings, err = audit_source("def broken(:", "dag.py")
        self.assertIsNone(findings)
        self.assertIsNotNone(err)

    def test_main_exit_codes_and_empty_dir_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            bad = Path(td) / "bad.py"
            bad.write_text('T(trigger_rule="all_done")')
            good = Path(td) / "good.py"
            good.write_text('T(trigger_rule="all_success")')
            empty = Path(td) / "empty"
            empty.mkdir()
            self.assertEqual(main([str(bad)]), 1)
            self.assertEqual(main([str(good)]), 0)
            self.assertEqual(main([str(empty)]), 2)
            self.assertEqual(main([str(Path(td) / "missing.py")]), 2)
            self.assertEqual(main(["--fail-on", "medium", str(good)]), 0)


if __name__ == "__main__":
    unittest.main()


class LiberoFixCases(unittest.TestCase):
    def test_named_cron_and_trigger_timetable(self):
        src = 'DAG("d", schedule="0 2 * * MON")\nx="{{ data_interval_start }}"'
        self.assertIn(("AF-GREEN-001", "high"), codes(src))
        self.assertIn("AF-GREEN-001", [c for c, _ in codes("DAG(timetable=CronTriggerTimetable('0 2 * * *'))")])

    def test_default_args_masking_and_soft_fail(self):
        src = 'DAG("d", default_args={"trigger_rule": "all_done", "soft_fail": True})'
        got = [c for c, _ in codes(src)]
        self.assertIn("AF-GREEN-003", got); self.assertIn("AF-GREEN-002", got)

    def test_constant_indirection(self):
        self.assertIn(("AF-GREEN-003", "high"), codes('R="all_done"\nT(trigger_rule=R)'))
        self.assertIn("AF-GREEN-002", [c for c, _ in codes("F=True\nS(soft_fail=F)")])

    def test_log_and_continue_and_bare_return(self):
        self.assertIn("AF-GREEN-006", [c for c, _ in codes("try:\n f()\nexcept Exception as e:\n print(e)\n")])
        self.assertIn("AF-GREEN-006", [c for c, _ in codes("def g():\n try:\n  f()\n except Exception:\n  return\n")])
        self.assertEqual(codes("try:\n import x\nexcept ImportError:\n pass\n"), [])

    def test_comments_do_not_suppress_or_invent(self):
        src = 'T(retries=2)\n# delete from t\nsql="INSERT INTO t SELECT 1"'
        self.assertIn("AF-GREEN-004", [c for c, _ in codes(src)])

    def test_empty_file_fails_closed(self):
        findings, err = audit_source("# only a comment\n", "dag.py")
        self.assertIsNone(findings); self.assertIsNotNone(err)

    def test_variable_default_redacted_and_severity(self):
        findings, _ = audit_source('Variable.get("fallback_key", default_var="FALLBACK-VALUE")', "d.py")
        self.assertNotIn("FALLBACK-VALUE", str(findings))
        self.assertIn(("AF-GREEN-005", "medium"), codes('Variable.get("batch_size", default_var="100")'))
        self.assertIn(("AF-GREEN-005", "high"), codes('Variable.get("s", default_var="dev")'))

    def test_suppression_requires_justification(self):
        src = 'T(trigger_rule="all_done")  # airflow-green-audit: ignore AF-GREEN-003 teardown beside verdict leaf'
        self.assertEqual(codes(src), [])
        src2 = 'T(trigger_rule="all_done")  # airflow-green-audit: ignore AF-GREEN-003'
        self.assertIn("AF-GREEN-003", [c for c, _ in codes(src2)])
