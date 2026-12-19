# Deck content (build the slides from this - 8 slides)

1. **Title** - DE-045 Data Contract Enforcement, Utilities Edition 45. "Promises in code, proof on every batch."
2. **The problem** - Feeds drift, arrive late, duplicate and carry impossible values; downstream trust erodes silently. Cost: wrong dashboards, wrong billing estimates, manual firefighting.
3. **Our approach** - One YAML contract per feed -> generated Spark Declarative Pipeline. Rules evaluated once; Silver and quarantine are two filters over the same view, so *every record has exactly one fate*.
4. **Architecture** - the ASCII diagram from the README, drawn as boxes: landing -> Bronze -> checked -> Silver / Quarantine -> Gold; job chain; approvals; dashboard.
5. **Proof, not promises** - table: B004 injected 42 fault types -> 42 detected with exact counts. 569 = 494 + 75; 53 = 25 + 28; unaccounted 0. Idempotent re-run. T1-T10 all PASS.
6. **Humans stay in control** - approval-gated replay: 3 approved -> Silver (REPLAYED), 1 pending stays out, 0 deleted; actor + time recorded.
7. **DS + AI, honestly** - Isolation Forest finds the planted outlier (#1, stable over 7 seeds) but a naive rule does too; AI incident note cites only evidence numbers (0 ungrounded), 16-call hard cap; a second AI use triages the open exception queue (advisory only), rule-based fallback.
8. **What we learned / next** - Platform auto-retry loops on source-data breaches (disabled); model rejects `temperature`, truncates long answers (fixed); native SDP quarantine would remove our manual view. Next: schema-registry integration, producer-facing contract reports, per-region SLAs.
