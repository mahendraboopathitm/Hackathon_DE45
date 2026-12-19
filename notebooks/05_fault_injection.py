# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Controlled fault injection (DEMO ONLY)
# MAGIC Writes batch **B004** with every fault class (schema drift, string-in-numeric, 12 exact duplicates, 15 negative/impossible kWh, 8 nulls, late file, truncated/partial files, replays, conflicts, malformed JSON). Each fault is labelled with the rule that must catch it. Then trigger `de45_daily_job`.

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
TASK = "05_fault_injection"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import data_generator as dg
labels = dg.build_fault_batch(common.ROOT, 4)
spark.createDataFrame(labels, "batch_id string, feed string, fault_type string, expected_rule string, field string, expected_rows long").createOrReplaceTempView("_fl")
spark.sql(f"""MERGE INTO {common.fq('de45_fault_labels')} t USING (SELECT *, current_timestamp() created_at FROM _fl) s
   ON t.batch_id = s.batch_id AND t.feed = s.feed AND t.expected_rule = s.expected_rule AND t.field = s.field AND t.fault_type = s.fault_type
   WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
print(len(labels), "faults labelled. Now trigger the job de45_daily_job.")
