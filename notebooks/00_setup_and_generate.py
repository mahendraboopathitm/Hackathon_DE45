# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup & synthetic data generation (DE-045)
# MAGIC Creates schema, landing Volume and the notebook-managed tables; writes the **normal** batches B001-B003 (CSV + JSON-lines + producer manifests). Idempotent: fixed seed -> identical bytes. Synthetic data only.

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
TASK = "00_setup_and_generate"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import data_generator as dg, support_tables
support_tables.create_all(spark)
print("landing root:", common.ROOT)

# COMMAND ----------

with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    summary = dg.generate_normal_batches(common.ROOT, batch_nos=(1, 2, 3))
    n = sum(len(dg.generate_meter_rows(b)) + len(dg.generate_outage_rows(b)) for b in (1, 2, 3))
    t = dg.outlier_truth()   # evaluation-only ground truth for the anomaly model (never a feature)
    rows = [(r, t["ops_date"], "ANOMALY" if r == t["region"] else "NORMAL", t["reason"] if r == t["region"] else None) for r in dg.REGIONS]
    spark.createDataFrame(rows, "region string, d string, label string, reason string").selectExpr(
        "region", "CAST(d AS DATE) ops_date", "label", "reason").createOrReplaceTempView("_gt")
    spark.sql(f"MERGE INTO {common.fq('de45_anomaly_ground_truth')} t USING _gt s ON t.region = s.region AND t.ops_date = s.ops_date "
              "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    run.set_counts(rows_in=n, rows_pass=n, rows_quarantined=0, files=len(summary) * 2)
    print(json.dumps(summary, indent=1))
