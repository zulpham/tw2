#!/usr/bin/env python3
"""Static audit for Airflow DAGs that can finish green over wrong data.

Stdlib only. Parses DAG files with `ast` — never imports or executes them,
never connects to Airflow, a warehouse, or the network, and never reads
credentials. Exit codes: 0 = no finding at/above --fail-on, 1 = findings
(the gate blocks), 2 = input error (missing/unparseable file, no files).
"""
import argparse
import ast
import json
import re
import sys
from pathlib import Path

CRON_LIKE = re.compile(r"^(@(daily|hourly|weekly|monthly|yearly|annually|midnight)|[\dA-Za-z\*/,\- ]+)$")
MASKING_RULES = {"all_done", "none_failed", "none_failed_min_one_success", "always"}
IDEMPOTENCY_MARKERS = ("on conflict", "merge into", "delete from", "insert overwrite",
                       "replace into", "truncate", "drop table if exists", "if_exists")
WRITE_MARKERS = ("insert into", "insert ", "copy ", "to_sql", "write_")


def const_str(node):
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def const_num(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return node.value
    return None


def kw(call, name):
    for k in call.keywords:
        if k.arg == name:
            return k.value
    return None


def strip_comments(source):
    import io, tokenize
    try:
        toks=[t for t in tokenize.generate_tokens(io.StringIO(source).readline)
              if t.type != tokenize.COMMENT]
        return tokenize.untokenize(toks)
    except Exception:
        return source


def audit_source(source, filename, airflow_version=3):
    try:
        tree = ast.parse(source, filename=filename)
    except SyntaxError as e:
        return None, f"{filename}:{e.lineno}: cannot parse Python: {e.msg}"
    if not tree.body or all(isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant)
                             for n in tree.body):
        return None, f"{filename}: empty file (fail closed, not a pass)"
    findings = []
    constants = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
            if isinstance(n.value, ast.Constant):
                constants[n.targets[0].id] = n.value.value
    def resolve(node):
        if isinstance(node, ast.Name) and node.id in constants:
            return constants[node.id]
        return node.value if isinstance(node, ast.Constant) else None
    suppressed = {}
    for i, line in enumerate(source.splitlines(), 1):
        m = re.search(r"airflow-green-audit:\s*ignore\s+(AF-GREEN-\d+)\s+\S", line)
        if m:
            suppressed.setdefault(i, set()).add(m.group(1))

    def add(code, severity, line, title, detail, fix):
        if code in suppressed.get(line, set()):
            return
        findings.append({"code": code, "severity": severity, "file": filename,
                         "line": line, "title": title, "detail": detail, "fix": fix})

    code = strip_comments(source)
    low = code.lower()
    uses_interval = any(s in code for s in ("data_interval_start", "data_interval_end",
                                              "{{ ds", "{{ds", "logical_date"))
    has_none_failed = "none_failed" in code
    has_idempotency = any(m in low for m in IDEMPOTENCY_MARKERS)
    has_write = any(m in low for m in WRITE_MARKERS)
    retries_seen = []

    for node in ast.walk(tree):
        # Swallowed exception: pass / return / log-and-continue, no raise
        if isinstance(node, ast.ExceptHandler):
            exc_names = []
            if node.type is not None:
                exc_names = [n.id for n in ast.walk(node.type) if isinstance(n, ast.Name)]
            import_only = exc_names and all(e in ("ImportError", "ModuleNotFoundError")
                                            for e in exc_names)
            def inert(stmt):
                return isinstance(stmt, (ast.Pass, ast.Return, ast.Expr))
            if not import_only and node.body and all(inert(b) for b in node.body) \
                    and not any(isinstance(b, ast.Raise) for b in ast.walk(node)):
                add("AF-GREEN-006", "high", node.lineno, "swallowed exception",
                    "An except block that passes, returns, or only logs turns a failed "
                    "load into a successful task (log-and-continue is a green lie).",
                    "Re-raise, or fail the task explicitly.")

        if not isinstance(node, ast.Call):
            continue
        func_name = ""
        if isinstance(node.func, ast.Name):
            func_name = node.func.id
        elif isinstance(node.func, ast.Attribute):
            func_name = node.func.attr

        # 1. Bare cron / @daily schedule (Airflow 3 zero-width interval)
        sched = kw(node, "schedule") or kw(node, "schedule_interval")
        if sched is not None:
            rv = resolve(sched)
            val = rv if isinstance(rv, str) else None
            if val and CRON_LIKE.match(val.strip()) and airflow_version >= 3:
                sev = "high" if uses_interval else "medium"
                add("AF-GREEN-001", sev, node.lineno, "bare cron schedule on Airflow 3",
                    f"schedule={val!r} is a trigger timetable on Airflow 3 "
                    "(create_cron_data_intervals defaults to False), so the data interval "
                    "can be zero-width and an interval filter selects nothing, every day, green."
                    if uses_interval else
                    f"schedule={val!r} is a trigger timetable on Airflow 3; if any task "
                    "filters on the data interval it will select a zero-width window.",
                    "Use CronDataIntervalTimetable (or DeltaDataIntervalTimetable) when tasks "
                    "need a real window, and fail the run if the window loaded zero rows.")

        if func_name == "CronTriggerTimetable" and airflow_version >= 3:
            add("AF-GREEN-001", "high" if uses_interval else "medium", node.lineno,
                "CronTriggerTimetable has a zero-width data interval",
                "CronTriggerTimetable fires at a point in time; tasks filtering on "
                "the data interval select an empty window.",
                "Use CronDataIntervalTimetable when tasks need a real window.")

        # 2. soft_fail sensor
        sf = kw(node, "soft_fail")
        if sf is not None and resolve(sf) is True:
            sev = "high" if has_none_failed else "medium"
            add("AF-GREEN-002", sev, node.lineno, "soft_fail sensor can skip the load",
                "soft_fail=True turns a sensor timeout into skipped; "
                + ("a none_failed downstream then still runs and can write zeros."
                   if has_none_failed else
                   "downstream tasks may be skipped while the run still finishes green."),
                "Let the sensor fail, or add an all_success verdict leaf plus a row-count "
                "check so a skipped load cannot produce a green run.")

        # 3. Masking trigger rules
        tr = kw(node, "trigger_rule")
        if tr is not None:
            rv = resolve(tr)
            val = rv if isinstance(rv, str) else None
            if val is None and isinstance(tr, ast.Attribute):
                val = tr.attr.lower()
            if val in MASKING_RULES:
                add("AF-GREEN-003", "high" if val in ("all_done", "always") else "medium",
                    node.lineno, f"trigger_rule={val!r} can mask a failed load",
                    "A DAG run is success when its leaf tasks are success or skipped. "
                    f"A {val} task that succeeds as (a) leaf can make the run green "
                    "while an upstream load failed or was skipped.",
                    "Make cleanup a teardown task, and end the DAG with an all_success "
                    "verdict leaf whose parents are every required task.")

        # 4. Retries (collected; judged after the walk)
        r = kw(node, "retries")
        if r is not None:
            rv = resolve(r)
            n = rv if isinstance(rv, (int, float)) else None
            if n is not None and n > 0:
                retries_seen.append((node.lineno, n))
        if func_name == "dict" or isinstance(node, ast.Dict):
            pass

        # 5. Variable.get with a default
        if func_name == "get" and isinstance(node.func, ast.Attribute):
            owner = node.func.value
            owner_name = owner.id if isinstance(owner, ast.Name) else getattr(owner, "attr", "")
            if owner_name in ("Variable", "Var") or (isinstance(owner, ast.Attribute)
                                                     and owner.attr == "Variable"):
                default = kw(node, "default_var")
                if default is None and len(node.args) >= 2:
                    default = node.args[1]
                if default is not None and not (
                        isinstance(default, ast.Constant) and default.value is None):
                    dv = const_str(default)
                    env_like = dv is not None and dv.lower() in (
                        "dev", "test", "staging", "stage", "prod", "production",
                        "dw", "warehouse", "public", "sandbox")
                    add("AF-GREEN-005", "high" if env_like or dv is None else "medium",
                        node.lineno,
                        "Variable.get default can silently retarget the load",
                        "Variable.get with a default (value redacted) means a missing "
                        "or renamed Variable quietly uses the fallback instead of failing.",
                        "Drop the default so a missing Variable fails loudly, or assert "
                        "the resolved target equals the expected environment before writing.")

    # dict-style default_args retries
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            for k, v in zip(node.keys, node.values):
                if const_str(k) == "retries":
                    n = const_num(v)
                    if n is not None and n > 0:
                        retries_seen.append((node.lineno, n))
                if const_str(k) == "trigger_rule" and const_str(v) in MASKING_RULES:
                    add("AF-GREEN-003", "high" if const_str(v) in ("all_done", "always")
                        else "medium", node.lineno,
                        f"default_args trigger_rule={const_str(v)!r} can mask a failed load",
                        "A masking trigger rule in default_args applies to every task; "
                        "a succeeding leaf can make the run green while a load failed.",
                        "Remove it from default_args; end with an all_success verdict leaf.")
                if const_str(k) == "soft_fail" and isinstance(v, ast.Constant) and v.value is True:
                    add("AF-GREEN-002", "high" if has_none_failed else "medium", node.lineno,
                        "default_args soft_fail=True can skip the load",
                        "soft_fail in default_args turns timeouts into skipped tasks "
                        "while the run can still finish green.",
                        "Remove it from default_args; let failures fail.")

    # 4. Retry + non-idempotent write
    if retries_seen and has_write and not has_idempotency:
        for line, n in retries_seen[:1]:
            add("AF-GREEN-004", "high", line, "retries over a non-idempotent write",
                f"retries={n:g} with an INSERT-style write and no ON CONFLICT / MERGE / "
                "delete-then-insert in this file: a task that commits, then fails and "
                "retries, doubles every row while the run ends green.",
                "Make the write idempotent for the data interval (delete the partition "
                "first, MERGE, or INSERT ... ON CONFLICT), then keep the retries.")

    findings.sort(key=lambda f: (f["line"], f["code"]))
    return findings, None


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("paths", nargs="+", help="DAG .py files (or directories, scanned recursively)")
    p.add_argument("--airflow-version", type=int, default=3, choices=(2, 3),
                   help="major Airflow version the DAGs run on (default 3)")
    p.add_argument("--fail-on", choices=("medium", "high"), default="high",
                   help="lowest severity that blocks (exit 1); default high")
    p.add_argument("--json", action="store_true", help="machine-readable output")
    args = p.parse_args(argv)

    files = []
    for raw in args.paths:
        path = Path(raw)
        if path.is_dir():
            files.extend(sorted(path.rglob("*.py")))
        elif path.is_file():
            files.append(path)
        else:
            print(f"input error: no such file or directory: {raw}", file=sys.stderr)
            return 2
    if not files:
        print("input error: no Python files to audit (fail closed, not a pass)", file=sys.stderr)
        return 2

    all_findings, errors = [], []
    for f in files:
        findings, err = audit_source(f.read_text(encoding="utf-8", errors="replace"),
                                     str(f), args.airflow_version)
        if err:
            errors.append(err)
        else:
            all_findings.extend(findings)
    if errors:
        for e in errors:
            print(f"input error: {e}", file=sys.stderr)
        return 2

    rank = {"medium": 1, "high": 2}
    blocking = [f for f in all_findings if rank[f["severity"]] >= rank[args.fail_on]]
    if args.json:
        print(json.dumps({"findings": all_findings, "blocking": len(blocking)}, indent=2))
    else:
        for f in all_findings:
            print(f"[{f['severity'].upper()}] {f['code']} {f['file']}:{f['line']} {f['title']}")
            print(f"       {f['detail']}")
            print(f"       fix: {f['fix']}")
        print(f"{len(all_findings)} finding(s), {len(blocking)} blocking "
              f"(fail-on={args.fail_on}), {len(files)} file(s) audited")
    return 1 if blocking else 0


if __name__ == "__main__":
    sys.exit(main())
