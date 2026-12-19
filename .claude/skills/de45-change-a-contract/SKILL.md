---
name: de45-change-a-contract
description: Safely add or change a data-contract rule (range, allowed values, pattern, freshness, new feed or column) in DE-045 - edit contracts.yaml, regenerate the pipeline SQL, extend fault injection, and prove it with the audit. Use when asked to change validation rules or onboard a feed.
---

# Change a contract

1. Edit `config/contracts.yaml` only (schema, not_null, unique_key, range_rules, allowed_values, patterns, freshness_max_lag_hours, min/max_rows_per_batch, replayable_fields).
2. Regenerate: `python src/pipeline_generator.py` (never hand-edit `pipelines/de45_contract_pipeline.sql`). Review the diff.
3. A new rule must have a *planted fault* in `src/data_generator.py` (`build_fault_batch`) and a label row (`feed, fault_type, expected_rule, field, expected_rows`) so T3 can prove it fires with the exact count.
4. A new feed also needs: landing dir + manifest, a Bronze/checked/Silver block (the generator loops over feeds), entries in `quarantine`, `violations` and Gold recon (also generated), and a notebook-managed table check in `support_tables.py` if you add state.
5. Deploy, run a `validate_only` update first (`databricks pipelines start-update <id> --validate-only`), then the job, then `tests/validation_checks`.
6. Changing a Bronze streaming query (new column) may need a full refresh of that table - files are immutable so it is safe, but timestamps change.
7. Replayable fields: only add a field to `replayable_fields` if a trusted source can repair it and the replay UNION branch in `silver_sql` is extended and tested.
