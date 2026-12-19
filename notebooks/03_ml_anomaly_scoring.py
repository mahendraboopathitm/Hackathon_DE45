# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Isolation-Forest anomaly scoring + honest evaluation
# MAGIC Features per region-day: kwh_z, voltage_z, reading_count_z, outage_z (z-scored on TRAINING batches B001-B002 only). Scores everything else. The seeded outlier must rank top-3; metrics are written to `de45_anomaly_eval`.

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
TASK = "03_ml_anomaly_scoring"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import anomaly_scorer as asc
with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    al.maybe_force_fail(TASK, FORCE)
    res = asc.run_scoring(spark, CONTRACTS, RUN_ID)
    run.set_counts(rows_in=res["scored"], rows_pass=res["scored"], rows_quarantined=0, **{k: v for k, v in res.items() if k != "scored"})
    print(json.dumps(res, indent=1, default=str))
    display(spark.sql(f"SELECT * FROM {common.fq('de45_anomaly_scores')} ORDER BY risk_score DESC"))
