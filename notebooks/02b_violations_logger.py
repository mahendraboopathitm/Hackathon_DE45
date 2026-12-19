# Databricks notebook source
# MAGIC %md
# MAGIC # 02b - Violations logger (alerts + event-log expectation metrics)
# MAGIC Runs right after the pipeline update: copies the SDP expectation metrics from the event log (reference copy) and raises one alert per batch with contract violations.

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
TASK = "02b_violations_logger"
print("run_id:", RUN_ID, "| task:", TASK)

# COMMAND ----------

q = common.fq
with al.PipelineRun(spark, RUN_ID, TASK, JOB_RUN_ID) as run:
    al.maybe_force_fail(TASK, FORCE)
    # 1) expectation metrics from the pipeline event log (never a dependency of the logic - reference only)
    for tbl in ("de45_bronze_meter", "de45_bronze_outage", "de45_silver_meter", "de45_silver_outage"):
        spark.sql(f"""
        INSERT INTO {q('de45_expectation_metrics')}
        SELECT origin.update_id, origin.flow_name, e.dataset, e.name, e.passed_records, e.failed_records, timestamp
        FROM event_log(TABLE({q(tbl)})) LATERAL VIEW explode(from_json(details:flow_progress.data_quality.expectations,
             'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) x AS e
        WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality.expectations IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM {q('de45_expectation_metrics')} m WHERE m.update_id = origin.update_id
                          AND m.dataset = e.dataset AND m.expectation = e.name AND m.flow_name = origin.flow_name)""")
    # 2) one alert per batch with violations (deduplicated on message)
    spark.sql(f"""
    INSERT INTO {q('de45_alerts')}
    SELECT uuid(), '{RUN_ID}', current_timestamp(), CASE WHEN errs > 0 THEN 'HIGH' ELSE 'LOW' END, 'CONTRACT_VIOLATIONS', 'SOURCE_DATA', feed, batch_id,
           concat(feed, ' batch ', batch_id, ': ', errs, ' record violations (ERROR), ', rules, ' distinct rules, ', warns, ' file/batch warnings'), false
    FROM (SELECT feed, batch_id, sum(CASE WHEN severity = 'ERROR' THEN record_count ELSE 0 END) errs,
                 count(DISTINCT rule_name) rules, sum(CASE WHEN severity = 'WARN' THEN 1 ELSE 0 END) warns
          FROM {q('de45_violations')} GROUP BY feed, batch_id) v
    WHERE NOT EXISTS (SELECT 1 FROM {q('de45_alerts')} a WHERE a.alert_type = 'CONTRACT_VIOLATIONS' AND a.feed = v.feed AND a.batch_id = v.batch_id
                      AND a.message = concat(v.feed, ' batch ', v.batch_id, ': ', v.errs, ' record violations (ERROR), ', v.rules, ' distinct rules, ', v.warns, ' file/batch warnings'))""")
    c = spark.sql(f"SELECT (SELECT count(*) FROM {q('de45_violations')}) v, (SELECT count(*) FROM {q('de45_quarantine')}) q, "
                  f"(SELECT count(*) FROM {q('de45_alerts')}) a").collect()[0]
    run.set_counts(rows_in=c.v, rows_pass=c.v, rows_quarantined=c.q, violation_rows=c.v, alerts_total=c.a)
    display(spark.sql(f"SELECT feed, batch_id, rule_name, field, severity, record_count FROM {q('de45_violations')} ORDER BY batch_id, feed, severity, rule_name"))
