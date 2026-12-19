---
name: de45-run-and-verify
description: How to deploy, run, and verify the DE-045 project on Databricks (CLI, job, pipeline update, fault batch, replay, T1-T10 audit) and how to debug the usual failures. Use when asked to run, demo, test or troubleshoot the pipeline.
---

# Run and verify (Databricks CLI, Windows PowerShell)

Profile: use the user's chosen profile (`databricks auth profiles`); never auto-pick. Warehouse id in `app/app.yaml`.
Use PowerShell for `/Workspace/...` paths (Git Bash rewrites them).

1. Deploy: delete and re-import the repo folder: `databricks workspace import-dir de45_data_contracts <workspace path> --overwrite`.
2. `notebooks/00_setup_and_generate` -> `01_create_pipeline_and_job` -> run job `de45_daily_job` (loads B001-B003).
3. Fault demo: `05_fault_injection` then run the job; replay: `06_quarantine_replay` with `seed_demo_approvals=yes apply=yes`.
4. Audit: run `tests/validation_checks` (expects a prior forced-failure run: job parameter `force_fail_task=02b_violations_logger`; the CLI needs `job_id` inside `--json`).
5. Regenerate SQL after any contract change: `python src/pipeline_generator.py`, redeploy.

## Verify with queries (all must hold)
* `de45_gold_recon`: `unaccounted_rows = 0` for every batch.
* B004 violations match `de45_fault_labels` exactly (T3).
* Re-triggering the pipeline changes no counts (T2).

## Known failure modes
| Symptom | Cause | Fix |
|---|---|---|
| Job task fails `ResourceConflict ... active update` | previous update still running or auto-retry loop | `databricks pipelines stop`, confirm `pipelines.numUpdateRetryAttempts=0` |
| Update FAILED "failed an expectation check" on a bronze table | FAIL-policy `bronze_feed_recognised` saw a record with no contract column | check the file's schema; malformed lines must carry `_corrupt_record` |
| AI step falls back to RULE_BASED | model unavailable / reply truncated / fenced / call cap reached | read the latest `de45_alerts` AI_ENDPOINT_UNAVAILABLE message; check `de45_ai_call_log` count |
| ai_query error about `temperature` | model does not accept it | do not pass it |
| Event-log expectation totals look inflated | metrics repeat per update | use the latest update only |
| Lakeview table "Invalid widget definition" | wrong table spec | use `widgetType: table`, `version: 2`, minimal encodings; pass serialized dashboard as a plain string |
