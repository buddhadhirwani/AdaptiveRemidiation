#!/usr/bin/env python3
"""
Prints the pipeline's result tables in the terminal (VS Code) - no browser needed.

  pip install databricks-sdk
  python tools/show_results.py                 # all sections
  python tools/show_results.py --only review   # audit | files | review | rejected | notifications | silver
  python tools/show_results.py --profile "<profile name from: databricks auth profiles>"
"""
import argparse, configparser, os, re, time
from databricks.sdk import WorkspaceClient

ap = argparse.ArgumentParser()
ap.add_argument("--profile"); ap.add_argument("--catalog", default="workspace")
ap.add_argument("--entity", default="mifrs_tran"); ap.add_argument("--only"); ap.add_argument("--limit", type=int, default=30)
a = ap.parse_args()
C, E = a.catalog, a.entity

def find_profile():           # pick the profile whose host matches databricks.yml
    try:
        host = re.search(r"host:\s*(\S+)", open(os.path.join(os.path.dirname(__file__), "..", "databricks.yml")).read()).group(1).rstrip("/")
        cp = configparser.ConfigParser(); cp.read(os.path.expanduser("~/.databrickscfg"))
        for name in cp.sections():
            if cp[name].get("host", "").rstrip("/") == host: return name
    except Exception:
        pass
    return None

w = WorkspaceClient(profile=a.profile or find_profile())
wh = next((x for x in w.warehouses.list()), None)
if wh is None: raise SystemExit("No SQL warehouse found in this workspace.")

def show(title, sql):
    r = w.statement_execution.execute_statement(warehouse_id=wh.id, statement=sql, wait_timeout="30s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(2); r = w.statement_execution.get_statement(r.statement_id)
    print(f"\n=== {title} ===")
    if r.status.state.value != "SUCCEEDED":
        print("  ERROR:", r.status.error.message if r.status.error else r.status.state); return
    cols = [c.name for c in r.manifest.schema.columns]
    rows = [[("" if v is None else str(v))[:60] for v in row] for row in (r.result.data_array if r.result else [])]
    if not rows: print("  (no rows)"); return
    widths = [max(len(c), *(len(x[i]) for x in rows)) for i, c in enumerate(cols)]
    print("  " + " | ".join(c.ljust(widths[i]) for i, c in enumerate(cols)))
    print("  " + "-+-".join("-" * x for x in widths))
    for x in rows: print("  " + " | ".join(v.ljust(widths[i]) for i, v in enumerate(x)))

L = a.limit
Q = {
 "files": ("Files (processed_files)", f"SELECT regexp_extract(source_file,'[^/]+$',0) AS file, status, rows_in, rows_silver, processed_at FROM {C}.dq_ops.processed_files ORDER BY processed_at DESC LIMIT {L}"),
 "audit": ("Audit log (latest 30)", f"SELECT issue_type, action, risk_score, rows_affected, substr(details,1,70) AS details FROM {C}.dq_ops.audit_log ORDER BY ts DESC LIMIT {L}"),
 "review": ("Pending review (grouped)", f"SELECT regexp_extract(source_file,'[^/]+$',0) AS file, issue_type, column_name, items, max_risk FROM {C}.dq_ops.v_review_summary ORDER BY items DESC LIMIT {L}"),
 "rejected": ("Rejected records", f"SELECT regexp_extract(source_file,'[^/]+$',0) AS file, issue_type, column_name, risk_score, reason FROM {C}.dq_ops.rejected_records ORDER BY rejected_at DESC LIMIT {L}"),
 "notifications": ("Latest notification", f"SELECT subject, substr(body,1,400) AS body FROM {C}.dq_ops.notifications ORDER BY created_at DESC LIMIT 1"),
 "silver": ("Silver row count", f"SELECT COUNT(*) AS silver_rows FROM {C}.silver.{E}"),
}
for k, (t, s) in Q.items():
    if not a.only or a.only == k: show(t, s)
