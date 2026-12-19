---
name: de45-project-guide
description: Explains the DE-045 data-contract lakehouse project - architecture, tables, files, design decisions and known limits. Use first when asked anything about this repo, its pipeline, tables, quarantine, replay, ML scoring or AI incident reports.
---

# DE-045 project guide

## What it is
Two synthetic feeds (FEED-A smart-meter CSV, FEED-B outage JSON-lines) land in a UC Volume. One serverless SDP (`de45_contract_pipeline`)
builds Bronze -> checked -> Silver / Quarantine -> Gold from `config/contracts.yaml`. A job (`de45_daily_job`) then logs violations,
scores anomalies and writes an AI incident note. Humans approve safe replays.

## Key objects (catalog `mahendra_m`, schema `utilities_data_contracts`)
| Object | Role |
|---|---|
| `de45_bronze_meter/outage`, `de45_batch_manifest` | raw all-STRING evidence + producer manifests (streaming tables) |
| `de45_meter_checked`, `de45_outage_checked` | every rule evaluated once: typed row, `violations` array, `is_valid` |
| `de45_silver_*` | valid rows (+ approved replays as `quality_flag='REPLAYED'`) |
| `de45_quarantine` | one row per rejected record, reasons, OPEN/RESOLVED |
| `de45_violations` | record/file/batch level violations (a view, never notebook-written) |
| `de45_gold_daily_ops`, `de45_gold_recon` | consumer facts; source = published + quarantined |
| `de45_pipeline_runs`, `de45_alerts`, `de45_incidents`, `de45_ai_call_log`, `de45_quarantine_approvals`, `de45_anomaly_*`, `de45_fault_labels`, `de45_test_results` | notebook-managed support tables |

## Files
`config/contracts.yaml` (contract) - `src/pipeline_generator.py` (config -> SQL) - `src/data_generator.py` (synthetic data, B004 fault batch + labels) -
`src/audit_logger.py` (run log, failure classes, retry) - `src/anomaly_scorer.py` - `src/ai_reporter.py` - `src/ai_triage.py` - `src/replay.py` - `src/pipeline_ops.py` (SDK) -
`notebooks/00..06` (+ `04b_ai_fix_triage`) - `tests/validation_checks.py` (T1-T10) - `dashboard/` (Lakeview) - `app/` (Streamlit ops console) - `docs/`.

## Design decisions an agent must respect
1. Quarantine is manual (no native SDP quarantine). Silver and quarantine are filters over the same `*_checked` view so bronze = silver + quarantine.
2. `ON VIOLATION FAIL UPDATE` is reserved for "wrong feed" (no recognisable column and not a corrupt record). Malformed lines are quarantined (`_corrupt_record`).
3. Replay is a UNION branch in Silver (materialized views cannot be MERGE targets); only APPROVED + contract-valid + single-violation records qualify.
4. Pipeline setting `pipelines.numUpdateRetryAttempts=0`: a contract breach is a source-data failure and must not be retried.
5. AI: grounded numbers only, hard cap 16 calls (shared by `ai_reporter` incident notes and `ai_triage` fix suggestions; triage is advisory and never writes quarantine/approvals/Silver), fallback to rule-based text; model rejects `temperature`; keep outputs short.
6. ML is a small-sample demo: a naive max|z| baseline matches the Isolation Forest on the planted outlier - never claim otherwise.

## Known limits
Synthetic and small; revenue-at-risk uses an assumed tariff; approvals in demo are safe-test; full refresh of Bronze re-reads all files.
