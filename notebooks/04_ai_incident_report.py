# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Evidence-grounded AI incident explanation
# MAGIC Evidence string from platform tables only -> ONE model call (shared cap in `contracts.yaml`) -> grounding check (every number must be in the evidence) -> `de45_incidents`. Falls back to a rule-based note if the model is unavailable (a downstream dependency, not a data issue).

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
TASK = "04_ai_incident_report"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import ai_reporter
with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    al.maybe_force_fail(TASK, FORCE)
    inc = ai_reporter.generate_incident(spark, CONTRACTS, RUN_ID)
    run.set_counts(rows_in=1, rows_pass=1, rows_quarantined=0, source=inc["source"], note=inc.get("note"))
    print("SOURCE:", inc["source"], "| note:", inc.get("note"))
    print(json.dumps({k: inc[k] for k in ("incident_summary", "root_cause", "recommended_next_action", "confidence")}, indent=1))
    print("---- EVIDENCE ----"); print(inc["evidence"])
