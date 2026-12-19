# Databricks notebook source
# MAGIC %md
# MAGIC # 04b - AI fix triage (advisory)
# MAGIC Groups the OPEN quarantine by feed and rule family -> ONE model call (shared cap in `contracts.yaml`) -> each suggestion is checked (closed action list, numbers present in the evidence, no replay advice without a replayable proposal) -> `de45_ai_fix_suggestions`.
# MAGIC Failed checks or an unavailable model fall back to deterministic suggestions. **This task never changes quarantine, approvals or Silver.**

# COMMAND ----------

import os, sys, json
sys.path.insert(0, os.path.abspath("../src"))
import common, audit_logger as al
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("force_fail_task", "")
JOB_RUN_ID = dbutils.widgets.get("job_run_id") or None
FORCE = dbutils.widgets.get("force_fail_task")
RUN_ID = al.new_run_id(JOB_RUN_ID)
CONTRACTS = common.load_contracts()
TASK = "04b_ai_fix_triage"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import ai_triage
with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    al.maybe_force_fail(TASK, FORCE)
    res = ai_triage.generate_triage(spark, CONTRACTS, RUN_ID)
    run.set_counts(rows_in=res["groups"], rows_pass=res["groups"], rows_quarantined=0,
                   ai_grounded=res["ai_grounded"], fallback=res["fallback"], note=res["note"])
    print(f"groups={res['groups']} ai_grounded={res['ai_grounded']} fallback={res['fallback']} rejected_by_checks={res['rejected_by_checks']} note={res['note']!r}")
    for d, r, s in res["rows"]:
        print(f"[{s}] {d['gid']} {d['feed']} {d['rule_name']}({d['fields']}) x{d['open_records']} -> {r['action_class']}: {r['suggestion']}")
    print("---- EVIDENCE ----"); print(res["evidence"])
