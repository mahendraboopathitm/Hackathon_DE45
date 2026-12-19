# AGENTS.md - DE-045 Data Contract Enforcement

Contract-driven lakehouse (Databricks, Unity Catalog `mahendra_m.utilities_data_contracts`) for two synthetic utility feeds.
`config/contracts.yaml` is the single source of truth; `src/pipeline_generator.py` generates the Spark Declarative Pipeline SQL.

Start with the skills in `.claude/skills/` (also readable as plain markdown by any agent):
* `de45-project-guide` - what exists, where, and why (read first)
* `de45-run-and-verify` - deploy, run the job, run the T1-T10 audit, common failures
* `de45-change-a-contract` - add or change a rule safely

Hard rules: synthetic data only; never edit `pipelines/de45_contract_pipeline.sql` by hand (regenerate); Bronze is immutable; nothing is
hard-deleted; AI model is `system.ai.claude-haiku-5-5` only with a cap of 16 calls (`ai_call_hard_cap`, counted in `de45_ai_call_log`); do not enable platform auto-retry
on the pipeline; never put credentials in the repo.
