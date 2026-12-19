# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Create the SDP pipeline and the Lakeflow job (Databricks SDK)
# MAGIC Idempotent: creates or updates the serverless triggered pipeline `de45_contract_pipeline` and the job `de45_daily_job` (pipeline update -> violations logger -> ML scoring -> AI report; a failed task stops the chain).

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
TASK = "01_create_pipeline_and_job"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

import pipeline_ops as po
w = po.client()
BASE = os.path.abspath("..")                       # /Workspace/Users/<me>/de45_data_contracts
NB_DIR = BASE + "/notebooks/"

# COMMAND ----------

pipe = {"name": po.PIPELINE_NAME, "serverless": True, "catalog": common.CATALOG, "schema": common.SCHEMA,
        "continuous": False, "development": False, "channel": "CURRENT",
        # a FAIL-policy contract breach is a SOURCE_DATA failure: retrying cannot fix it, so never auto-retry the update
        "configuration": {"pipelines.numUpdateRetryAttempts": "0"},
        "libraries": [{"file": {"path": BASE + "/pipelines/de45_contract_pipeline.sql"}}]}
pid = po.find_pipeline_id(w)
if pid:
    w.api_client.do("PUT", f"/api/2.0/pipelines/{pid}", body={**pipe, "id": pid})
else:
    pid = w.api_client.do("POST", "/api/2.0/pipelines", body=pipe)["pipeline_id"]
print("pipeline_id:", pid)

# COMMAND ----------

common_params = {"job_run_id": "{{job.run_id}}", "force_fail_task": "{{job.parameters.force_fail_task}}"}
def task(key, nb, dep=None, extra=None):
    t = {"task_key": key, "notebook_task": {"notebook_path": NB_DIR + nb, "source": "WORKSPACE",
         "base_parameters": {**common_params, **(extra or {})}}, "timeout_seconds": 1800}
    if dep:
        t["depends_on"] = [{"task_key": dep}]
    return t
job = {"name": po.JOB_NAME, "max_concurrent_runs": 1, "parameters": [{"name": "force_fail_task", "default": ""}],
       "tasks": [task("02_run_pipeline_update", "02_run_pipeline_update", None, {"pipeline_id": pid}),
                 task("02b_violations_logger", "02b_violations_logger", "02_run_pipeline_update"),
                 task("03_ml_anomaly_scoring", "03_ml_anomaly_scoring", "02b_violations_logger"),
                 task("04_ai_incident_report", "04_ai_incident_report", "03_ml_anomaly_scoring"),
                 task("04b_ai_fix_triage", "04b_ai_fix_triage", "04_ai_incident_report")]}
jid = po.find_job_id(w)
if jid:
    w.api_client.do("POST", "/api/2.1/jobs/reset", body={"job_id": jid, "new_settings": job})
else:
    jid = w.api_client.do("POST", "/api/2.1/jobs/create", body=job)["job_id"]
print("job_id:", jid)
dbutils.notebook.exit(json.dumps({"pipeline_id": pid, "job_id": jid}))
