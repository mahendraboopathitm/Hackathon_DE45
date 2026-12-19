# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Trigger the SDP pipeline update (SDK) and wait
# MAGIC `pipelines.start_update` + wait. Failure of the update (e.g. a FAIL-policy contract expectation) fails this task, is classified, and stops the job chain.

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
TASK = "02_run_pipeline_update"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import pipeline_ops as po
dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.dropdown("full_refresh", "no", ["no", "yes"])
w = po.client()
PID = dbutils.widgets.get("pipeline_id") or po.find_pipeline_id(w)
q = common.fq
def counts():
    r = spark.sql(f"SELECT (SELECT count(*) FROM {q('de45_bronze_meter')}) + (SELECT count(*) FROM {q('de45_bronze_outage')}) b, "
                  f"(SELECT count(*) FROM {q('de45_silver_meter')} WHERE quality_flag<>'REPLAYED') + (SELECT count(*) FROM {q('de45_silver_outage')} WHERE quality_flag<>'REPLAYED') s, "
                  f"(SELECT count(*) FROM {q('de45_quarantine')}) q").collect()[0]
    return r.b, r.s, r.q
try:
    before = counts()
except Exception:
    before = (0, 0, 0)    # first ever update: tables do not exist yet

# COMMAND ----------

with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    al.maybe_force_fail(TASK, FORCE)
    res = po.run_update(w, PID, full_refresh=(dbutils.widgets.get("full_refresh") == "yes"))
    after = counts()
    run.set_counts(rows_in=after[0] - before[0], rows_pass=after[1] - before[1], rows_quarantined=after[2] - before[2],
                   pipeline_id=PID, update=res, totals={"bronze": after[0], "silver": after[1], "quarantine": after[2]})
    print(json.dumps({"update": res, "before(bronze,silver,quarantine)": before, "after": after}, indent=1))
