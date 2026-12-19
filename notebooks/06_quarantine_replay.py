# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Approval-gated quarantine replay (SAFE MODE)
# MAGIC `propose` writes PENDING proposals. `seed_demo_approvals=yes` pre-approves 3 replayable records as a reviewer would (synthetic data = safe test mode). `apply=yes` triggers a pipeline update: only APPROVED records that re-pass the contract reach Silver; nothing is deleted.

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
TASK = "06_quarantine_replay"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import replay, pipeline_ops as po
dbutils.widgets.dropdown("seed_demo_approvals", "no", ["no", "yes"])
dbutils.widgets.dropdown("apply", "no", ["no", "yes"])
with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    n_prop = replay.propose(spark)
    seeded = replay.preseed_demo_approvals(spark, 3) if dbutils.widgets.get("seed_demo_approvals") == "yes" else []
    upd = None
    if dbutils.widgets.get("apply") == "yes":
        w = po.client(); upd = po.run_update(w, po.find_pipeline_id(w))
        spark.sql(f"UPDATE {common.fq('de45_quarantine_approvals')} SET applied_at = current_timestamp() WHERE status = 'APPROVED' AND applied_at IS NULL")
    run.set_counts(rows_in=n_prop, rows_pass=len(seeded), rows_quarantined=0, proposed=n_prop, seeded=seeded, update=upd)
    print(f"proposed={n_prop} pre-approved={len(seeded)} applied={upd}")
    display(spark.sql(f"SELECT status, replayable, count(*) n FROM {common.fq('de45_quarantine_approvals')} GROUP BY 1, 2 ORDER BY 1, 2"))
