# DE-045 - Data Contract Enforcement (Utilities Edition 45)

A contract-driven lakehouse for two utility feeds. Producers promise a schema, ranges, uniqueness, freshness and volume; the platform
**proves** each promise on every batch, keeps bad records out of Silver/Gold, quarantines them with reasons, lets a human approve
safe replays, scores anomalies, and explains incidents from evidence. **Synthetic data only.**

* Workspace: `https://diggibyte.databricks.com` - catalog `mahendra_m`, schema `utilities_data_contracts`, volume `grid_landing_zone`
* Pipeline: `de45_contract_pipeline` (id `11a497e5-1b43-40a0-b218-b13660dcfff8`, serverless, triggered)
* Job: `de45_daily_job` (id `237460302027938`)
* Dashboard: "DE-045 GridGuard Contract Control Room" (Lakeview, published; source `dashboard/build_dashboard.py`). The stacked contract-ledger chart's rendering is not visually confirmed; its dataset is.
* Ops app: `app/` - **GridGuard Contract Control Room** (Streamlit, Databricks Apps format). Deployed as `de45-ops-console` (https://de45-ops-console-7474644116043573.aws.databricksapps.com, state RUNNING). Verified locally against live data; the deployed instance was not viewed by the build agent (SSO redirect). Its service principal has: warehouse CAN_USE, USE CATALOG/USE SCHEMA/SELECT on the schema, MODIFY on `de45_quarantine_approvals` only, and CAN_RUN on the pipeline.
* Docs: `docs/TRACEABILITY.md`, `docs/DEMO_SCRIPT.md`, `docs/DECK_CONTENT.md`. Agent onboarding: `AGENTS.md` and `.claude/skills/` (project guide, run-and-verify, change-a-contract).
* Code: `/Workspace/Users/<your-user>/de45_data_contracts/`

## 1. Architecture

```
 producers (synthetic)                       landing zone (UC Volume grid_landing_zone, immutable)
 FEED-A smart-meter CSV  ----+--->  feed_a_meter/batch_id=Bxxx/*.csv
 FEED-B outage JSON-lines ---+--->  feed_b_outage/batch_id=Bxxx/*.json
 producer manifests (declared rows, landed_at, sha256) ---> manifests/<feed>/manifest_Bxxx.json
                                         |
                      +------------------v--------------------------------------------+
                      |  ONE serverless SDP  de45_contract_pipeline  (triggered)       |
                      |  generated from config/contracts.yaml by pipeline_generator.py |
                      |                                                                |
                      |  BRONZE  streaming tables (Auto Loader, all-STRING, raw proof) |
                      |    de45_bronze_meter  de45_bronze_outage  de45_batch_manifest  |
                      |    EXPECT ... ON VIOLATION FAIL UPDATE  (wrong-feed schema)    |
                      |    EXPECT _rescued_data IS NULL         (additive drift, ALERT)|
                      |                  |                                             |
                      |  de45_meter_checked / de45_outage_checked  (materialized views)|
                      |    typed row + array<violation> + is_valid  <-- every rule once|
                      |           |                              |                     |
                      |  SILVER   v  is_valid                    v  NOT is_valid       |
                      |  de45_silver_meter/outage        de45_quarantine (manual)      |
                      |  EXPECT constraints (ALERT)      one row per rejected record   |
                      |  + approved replays (UNION)      reasons, status OPEN/RESOLVED |
                      |           |                              |                     |
                      |  de45_violations (record + file + batch level rules)           |
                      |  GOLD  de45_gold_daily_ops (region-day facts + quality status) |
                      |        de45_gold_recon     (source = published + quarantined)  |
                      +---------------------------+------------------------------------+
                                                  |
   Lakeflow Job de45_daily_job  (a failed task stops the chain; every task logged to de45_pipeline_runs)
   02_run_pipeline_update -> 02b_violations_logger -> 03_ml_anomaly_scoring -> 04_ai_incident_report -> 04b_ai_fix_triage
        (SDK start+wait)       (alerts, event-log      (IsolationForest        (ai_query, grounded,     (ai_query, advisory fix
                                expectation metrics)    + honest evaluation)    shared call cap)          per rule group)
                                                  |
   Human in the loop:  06_quarantine_replay -> de45_quarantine_approvals (PENDING -> APPROVED/REJECTED)
                       next pipeline update replays ONLY approved + contract-valid records into Silver
   Consumers:          Lakeview dashboard (health, DQ, affected records, business impact, anomalies, AI incident)
```

### Why SDP, and where its limits forced manual work

| Need | SDP gives | Limit we hit -> what we did |
|---|---|---|
| Incremental, exactly-once file ingest | Auto Loader streaming tables with engine-managed checkpoints | Nothing to build; re-trigger loads 0 new rows (T2). |
| Declarative quality rules | `EXPECT` with ALERT / DROP / FAIL | Expectations are **row-local** and cannot carry a *reason list* or route rows. All rules live once in `de45_*_checked` (an array of violations); Silver `EXPECT`s are generated from the same contract and act as a tripwire (always 0 failures). |
| Quarantine | **Not GA / not native** | Built explicitly: `de45_quarantine` is a materialized view = `NOT is_valid`. One row per rejected record, so `bronze = silver + quarantine` holds exactly (T1). |
| Replay / MERGE into Silver | Materialized views cannot be MERGE targets | Replay is declarative: Silver has a `UNION ALL` branch that includes a quarantined record only if its approval is APPROVED, its only violation was the repaired field, the new value passes the contract, and no valid record with that key exists. |
| Window functions in streaming tables | Not allowed on non-time windows | Bronze stays raw; `bronze_row_id`, file-level windows and global de-dup are computed in the batch MV. |
| Fail loudly | `ON VIOLATION FAIL UPDATE` | Used only for "wrong feed" (record has no recognisable contract column). **Auto-retry must be off** (`pipelines.numUpdateRetryAttempts=0`) - see Lessons. |

ML scoring, the AI incident note and the AI fix triage are notebook tasks because they are not declarative.

## 2. The contract (`config/contracts.yaml`)

Per feed: schema, not_null, unique_key / business_key, range_rules, allowed_values, patterns, `freshness_max_lag_hours`,
`min/max_rows_per_batch`, `replayable_fields`. `src/pipeline_generator.py` turns it into `pipelines/de45_contract_pipeline.sql`
(change the contract, regenerate, redeploy - no rule is hand-written twice).

Rules enforced: schema (missing / extra column), completeness (not_null), type, range, allowed values, pattern, future timestamp,
uniqueness (in-batch and against published data: `published_duplicate` vs `published_conflict`), freshness lag, control total
(declared vs actual rows), row-count band, malformed record.

## 3. Setup and run order

1. Deploy the repo folder to the workspace (`databricks workspace import-dir`).
2. Run `notebooks/00_setup_and_generate` (schema, volume, support tables, batches B001-B003 + manifests).
3. Run `notebooks/01_create_pipeline_and_job` (SDK creates the pipeline and `de45_daily_job`).
4. Run the job (loads B001-B003, scores anomalies, writes the first incident).
5. Demo faults: `notebooks/05_fault_injection` (writes B004) then run the job again.
6. Review and replay: `notebooks/06_quarantine_replay` (`seed_demo_approvals=yes`, `apply=yes` for the safe-test mode).
7. Audit: `tests/validation_checks` (T1-T10). Forced-failure proof: run the job with parameter `force_fail_task=02b_violations_logger`.

## 4. Verified results (real output from this workspace)

| Phase | Evidence |
|---|---|
| 1 Data | A: 600 / 600 / 585 rows, B: 60 / 60 / 60; B003 EAST planted outlier (105 readings, 29.9 kWh avg, 225.6 V) |
| 2 Bronze | 1,785 meter + 180 outage rows; second update wrote 0 rows (counts and `_ingested_at` unchanged) |
| 3 Contract engine | clean batches: 0 violations / 0 quarantine; B004: 42 injected fault types, **42/42 detected with exact counts** |
| 4 Gold + ML | Gold shows the EAST outlier and `INCOMPLETE_SOURCE` on the fault day; outlier ranks #1 (risk 0.584 vs 0.538), stable across 7 seeds |
| 5 AI | (a) grounded incident for B004 from `system.ai.claude-haiku-5-5`, 0 ungrounded numbers; (b) AI fix triage: the 21 open rule groups each got a model-written, checked suggestion (`de45_ai_fix_suggestions`), advisory only. **12 of 16 calls used** (cap raised from 8 with owner approval) |
| 6 Orchestration | job run: 4 tasks SUCCESS in order, timings in `de45_pipeline_runs` |
| 7 Faults | B004: meter 569 = 494 + 75, outage 53 = 25 + 28; Silver 0 invalid rows / 0 duplicates; retry changed nothing |
| 8 Replay | 3 approved records reached Silver as `REPLAYED`; 1 pending did not; 103 quarantine rows kept (3 RESOLVED) |
| 9 Audit | **T1-T10: 10/10 PASS** (`de45_test_results`); T10 = AI fix triage: 21/21 model-written, 0 ungrounded, advisory only |

## 5. Hidden enterprise cases covered

* **Wrong-feed vs bad record**: a malformed JSON line must be quarantined, a wholly unrecognisable schema must stop the run.
* **Partial / truncated files**: control totals (declared vs actual) and row bands; partner file missing a column is flagged per file, not hidden by the other file.
* **Duplicates across time**: same key + same values later = `published_duplicate` (safe to close); same key + different values = `published_conflict` (manual review). Never silently overwrite published data.
* **Late data**: freshness measured from manifest landing time; Gold marks the day `INCOMPLETE_SOURCE` instead of presenting a silently low number.
* **Failure classification**: TRANSIENT_TECHNICAL / SOURCE_DATA / DOWNSTREAM_DEPENDENCY / UNCLASSIFIED in the run log; retries only for transient errors.
* **Safe replay**: only approved, contract-valid fixes; actor and time recorded; nothing hard-deleted; Bronze immutable.
* **AI guardrails**: evidence from tables only, numbers must appear in the evidence, call cap enforced from a log table, rule-based fallback when the model is unavailable.
* **AI never decides**: fix triage is advisory. Its action list is closed, it cannot suggest a replay for a group with no replayable proposal (checked in code), and `src/ai_triage.py` writes only `de45_ai_fix_suggestions` (T10 asserts this). Replay still needs a human approval and a contract-valid value.

## 6. Deviations from the written plan (and why)

1. **Names**: business-level schema/volume (`utilities_data_contracts`, `grid_landing_zone`); tables keep the `de45_` prefix.
2. **`de45_violations` is a materialized view**, not notebook-populated, so it can never disagree with the data. The notebook (`02b`) raises alerts and copies event-log expectation metrics.
3. **Job order**: violations logger runs *before* the AI task (the AI evidence needs the violations); the plan text listed it after.
4. **Replay is a declarative UNION branch**, not MERGE (materialized views cannot be MERGE targets).
5. **Phase 3's "plant 20 bad rows" test** is covered by the larger B004 fault batch (42 labelled fault types with exact expected counts) instead of a separate 20-row plant.
6. **ML**: on this single, very large planted anomaly the naive `max|z|` baseline also ranks the outlier #1, so the Isolation Forest is **not shown to be better** than a simple rule. precision@5 is capped at 0.2 (one positive in five slots). It is a small-sample demonstration.

## 7. Lessons from the build (things that went wrong, now fixed)

* First B004 run **failed the update loudly** (as designed) but the malformed JSON line looked like a wrong-feed record. Fix: capture the raw bad line with `columnNameOfCorruptRecord`.
* A failed update was **auto-retried forever** by the platform (`RETRY_ON_FAILURE`). A source-data breach cannot be fixed by retrying, so retries are disabled for this pipeline.
* The model rejects `temperature`; replies were truncated at 700 / 1500 tokens and wrapped in code fences. Three of the eight AI calls went on diagnosing this. The parser now tolerates fences, limits the answer length and logs the reply tail.
* Expectation metrics in the event log are per update; sum only the latest update per dataset.
* AI triage, first run: the replayable-proposal count was summed once per rule key instead of once per group (read 20, truth 1) and counted already-approved rows. Fixed to count PENDING proposals once per group; the first run's rows stay in the table as history, and the app and T10 read only the latest run. A later run's model reply failed JSON parsing at one entry; the parser now salvages every valid entry and retries, with the failure position logged.

## 8. Limitations and assumptions

* Synthetic data, five regions, two feeds; one fault batch. Row counts are small (hundreds), so ML metrics are illustrative.
* The anomaly model scores region-days and uses ground truth only for evaluation.
* Revenue at risk uses an **assumed** tariff of 0.15 USD/kWh and only counts rejected meter readings whose kWh is within range.
* "Approval" is a recorded decision in `de45_quarantine_approvals`; the 3 demo approvals are pre-seeded test approvals by a demo actor (safe-test mode), not a real reviewer identity.
* Full-refreshing Bronze re-reads all landing files (files are immutable, so it is safe, but timestamps change).
* The dashboard's two bar charts were not visually confirmed; tables and counters were.
* AI fix triage groups by feed and rule family and is advisory; its suggestions were read for plausibility but not reviewed by a domain expert.
