# Requirements traceability (DE-045)

Every phrase of the problem statement -> the artifact that delivers it -> the test that proves it.
Tests T1-T10 live in `tests/validation_checks.py` and write PASS/FAIL + evidence to `de45_test_results`.

| # | Problem-statement requirement | Artifact | Proof |
|---|---|---|---|
| 1 | At least two feeds, CSV + JSON | `de45_bronze_meter` (CSV), `de45_bronze_outage` (JSON-lines); generator `src/data_generator.py` | Phase 1 counts; T1 |
| 2 | Bronze / Silver / Gold | SDP streaming tables -> `*_checked` -> `de45_silver_*` -> `de45_gold_daily_ops`, `de45_gold_recon` | T1, T4 |
| 3 | Metadata-driven checks | `config/contracts.yaml` -> `src/pipeline_generator.py` -> `pipelines/de45_contract_pipeline.sql` | T3 (42 rules fired, 42/42 faults detected with exact counts) |
| 3a | Schema checks | `schema_missing_column`, `schema_extra_column`, `type_cast`, bronze FAIL expectation | T3, T8 |
| 3b | Completeness | `not_null` per column, `row_band`, `control_total_mismatch` | T3 |
| 3c | Uniqueness | `unique_key`, `published_duplicate`, `published_conflict` | T3, T2 |
| 3d | Freshness | `freshness_lag` from manifest landing time; Gold `INCOMPLETE_SOURCE` | T4 |
| 3e | Reconciliation | `de45_gold_recon` (source = published + quarantined, replays separate) | T1 |
| 4 | Data-science component with evaluation | `src/anomaly_scorer.py`, notebook 03, `de45_anomaly_scores`, `de45_anomaly_eval` | T5 (rank 1, stable over 7 seeds; baseline also rank 1 - disclosed) |
| 5 | BI view: health, DQ, affected records, business impact | Lakeview dashboard "DE-045 Data Contract Operations" (3 pages) | Dashboard rendered with live data |
| 6 | Lightweight app / ops interface to inspect an exception and approve a safe action | `app/app.py` (Streamlit ops console) + `notebooks/06_quarantine_replay` + `de45_quarantine_approvals` | Phase 8 verification; T7 |
| 7 | Structured logs and run status | `de45_pipeline_runs`, `de45_alerts`, `de45_expectation_metrics`, SDP event log | T8, T9 |
| 8 | AI incident explanation | `src/ai_reporter.py`, notebook 04, `de45_incidents` (evidence stored with the answer) | T6 (0 ungrounded numbers, calls within the cap) |
| 8b | AI fix triage for open exceptions (advisory) | `src/ai_triage.py`, notebook 04b, `de45_ai_fix_suggestions`, app Exception Queue panel | T10 |
| 9 | Distinguish transient technical vs source-data vs downstream dependency | `src/audit_logger.py` classes; run log `failure_class` | T9 (forced failure = DOWNSTREAM_DEPENDENCY; AI outage = DOWNSTREAM_DEPENDENCY; contract breach = SOURCE_DATA) |
| 10 | Retries | `audit_logger.retry` (transient only); platform auto-retry disabled for contract breaches | Lessons in README |
| 11 | Idempotency | Auto Loader checkpoints; deterministic `bronze_row_id`; declarative MVs | T2 (re-trigger: identical counts, 0 duplicates) |
| 12 | Audit | approvals with actor + time; nothing hard-deleted; Bronze immutable; source -> bronze -> violation -> quarantine -> silver trace | T7 |
| 13 | Synthetic data only | `src/data_generator.py` (seeded, no real data) | n/a |
| 14 | Code + README | repo `de45_data_contracts/`, `README.md` | this file |
| 15 | Demo video, deck | **to be recorded / built by the team** - script: `docs/DEMO_SCRIPT.md`; content: `docs/DECK_CONTENT.md` | n/a |

## Test catalogue

| Test | Asserts |
|---|---|
| T1 | per feed and batch: bronze = silver(non-replayed) + quarantine; Gold recon has 0 unbalanced batches |
| T2 | re-triggering the pipeline leaves every table count identical; 0 duplicate published keys |
| T3 | every contract rule fired in B004; each injected fault's detected count equals its label |
| T4 | only the late batch is STALE; freshness violations show lag 52.0h > 6h |
| T5 | seeded outlier ranks top-3 and is stable across 7 seeds; metrics and baseline are displayed |
| T6 | every number in the B004 incident text appears in its evidence; model is the allowed one; calls <= 8 |
| T7 | one OPEN and one RESOLVED record traced end to end |
| T8 | event log shows updates, expectation metrics, drift failures on B004, 0 Silver failures, loud FAIL-policy failures |
| T9 | real timings on all SUCCESS rows; forced failure = downstream tasks UPSTREAM_FAILED, 0 AI calls by that run |
