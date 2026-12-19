"""Notebook-managed Delta tables (everything NOT produced declaratively by the SDP pipeline).
The pipeline owns: bronze_*, batch_manifest, *_checked, silver_*, quarantine, violations, gold_*."""
from __future__ import annotations

from common import CATALOG, SCHEMA, VOLUME, fq

DDL = {
"de45_pipeline_runs": """CREATE TABLE IF NOT EXISTS {t} (
  run_id STRING, job_run_id STRING, task STRING, status STRING,
  failure_class STRING COMMENT 'TRANSIENT_TECHNICAL|SOURCE_DATA|DOWNSTREAM_DEPENDENCY|UNCLASSIFIED',
  rows_in BIGINT, rows_pass BIGINT, rows_quarantined BIGINT,
  started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE, error_msg STRING, details STRING
) USING DELTA COMMENT 'Structured run log: one row per task per run'""",
"de45_quarantine_approvals": """CREATE TABLE IF NOT EXISTS {t} (
  approval_id STRING, bronze_row_id STRING, feed STRING, batch_id STRING, violation STRING,
  proposed_fix STRING COMMENT 'JSON: action, field, new_value, basis',
  replayable BOOLEAN, status STRING COMMENT 'PENDING|APPROVED|REJECTED',
  requested_at TIMESTAMP, approved_by STRING, approved_at TIMESTAMP, applied_at TIMESTAMP,
  safe_test_mode BOOLEAN, note STRING
) USING DELTA COMMENT 'Approval gate: only APPROVED rows are replayed into Silver (by the pipeline). Never deleted.'""",
"de45_anomaly_scores": """CREATE TABLE IF NOT EXISTS {t} (
  region STRING, ops_date DATE, risk_score DOUBLE, risk_rank INT, top_feature STRING,
  kwh_z DOUBLE, voltage_z DOUBLE, reading_count_z DOUBLE, outage_z DOUBLE,
  model_version STRING, scored_at TIMESTAMP
) USING DELTA COMMENT 'IsolationForest risk per region-day (higher = more anomalous)'""",
"de45_anomaly_eval": """CREATE TABLE IF NOT EXISTS {t} (
  model_version STRING, metric STRING, value DOUBLE, detail STRING, evaluated_at TIMESTAMP
) USING DELTA COMMENT 'Honest evaluation of the anomaly model'""",
"de45_anomaly_ground_truth": """CREATE TABLE IF NOT EXISTS {t} (
  region STRING, ops_date DATE, label STRING, reason STRING
) USING DELTA COMMENT 'EVALUATION ONLY - never a model feature'""",
"de45_fault_labels": """CREATE TABLE IF NOT EXISTS {t} (
  batch_id STRING, feed STRING, fault_type STRING, expected_rule STRING, field STRING,
  expected_rows BIGINT, created_at TIMESTAMP
) USING DELTA COMMENT 'What was injected, to prove every fault is detected'""",
"de45_incidents": """CREATE TABLE IF NOT EXISTS {t} (
  incident_id STRING, run_id STRING, created_at TIMESTAMP, source STRING,
  incident_summary STRING, root_cause STRING, recommended_next_action STRING, confidence STRING,
  evidence STRING, model STRING, grounded BOOLEAN, ungrounded_numbers ARRAY<STRING>
) USING DELTA COMMENT 'AI incident explanation + the exact evidence it was given'""",
"de45_ai_fix_suggestions": """CREATE TABLE IF NOT EXISTS {t} (
  suggestion_id STRING, run_id STRING, created_at TIMESTAMP, feed STRING, rule_name STRING, fields STRING,
  open_records BIGINT, replayable_proposals BIGINT, action_class STRING, suggestion STRING, rationale STRING,
  source STRING COMMENT 'AI_GROUNDED|RULE_BASED_FALLBACK', model STRING, evidence STRING
) USING DELTA COMMENT 'ADVISORY AI triage of open quarantine groups. Never changes quarantine, approvals or Silver.'""",
"de45_alerts": """CREATE TABLE IF NOT EXISTS {t} (
  alert_id STRING, run_id STRING, created_at TIMESTAMP, severity STRING, alert_type STRING,
  failure_class STRING, feed STRING, batch_id STRING, message STRING, acknowledged BOOLEAN
) USING DELTA COMMENT 'Contract-violation and pipeline alerts'""",
"de45_ai_call_log": """CREATE TABLE IF NOT EXISTS {t} (
  call_id STRING, called_at TIMESTAMP, model STRING, purpose STRING, run_id STRING, status STRING
) USING DELTA COMMENT 'Every model call, for the hard budget cap'""",
"de45_expectation_metrics": """CREATE TABLE IF NOT EXISTS {t} (
  update_id STRING, flow_name STRING, dataset STRING, expectation STRING,
  passed_records BIGINT, failed_records BIGINT, logged_at TIMESTAMP
) USING DELTA COMMENT 'SDP expectation metrics copied from the pipeline event log (reference copy)'""",
"de45_test_results": """CREATE TABLE IF NOT EXISTS {t} (
  test_id STRING, test_name STRING, status STRING, detail STRING, run_at TIMESTAMP
) USING DELTA COMMENT 'Self-audit evidence (tests/validation_checks)'""",
}


def create_all(spark) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} COMMENT 'Utilities data-contract enforcement platform (DE-045)'")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME} COMMENT 'Raw landing zone for producer feeds (immutable once landed)'")
    for name, ddl in DDL.items():
        spark.sql(ddl.replace("{t}", fq(name)))
