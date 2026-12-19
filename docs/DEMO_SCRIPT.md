# 5-minute demo script (with the numbers you should see)

Pre-flight (before recording): all objects exist; B001-B004 are loaded, replay applied, audit run. To re-demo the fault live, either
re-create the schema from scratch or just walk through the stored B004 results (recommended: a live pipeline update takes ~2 minutes).

**0:00-0:30 - The problem.** "Utilities feeds break their promises: late files, duplicates, impossible meter readings, drifting
schemas. We make the promise a contract and prove it on every batch." Show `config/contracts.yaml` (one file, two feeds).

**0:30-1:15 - Architecture.** Show the ASCII diagram in the README. Say: one serverless Spark Declarative Pipeline for Bronze/Silver/Gold;
ML and AI are notebook tasks; a Lakeflow job chains them and stops on failure. Say plainly why quarantine is *manual*: SDP has no native
quarantine, so it is an explicit view - one row per rejected record.

**1:15-2:00 - Clean batches.** Dashboard page 1. Row conservation: B001-B003 BALANCED (A 600/600/585, B 60/60/60), 0 violations.
Point at Gold: B003 EAST stands out (105 readings, 29.9 kWh avg) - that is the planted anomaly.

**2:00-3:15 - Fault batch B004.** "Batch 4 carries 42 kinds of fault: schema drift, text in numeric fields, 12 duplicates, 15 impossible kWh,
8 nulls, a file 52 hours late, a truncated file, a malformed JSON line." Dashboard page 2: violations table. Numbers: meter 569 rows =
494 published + 75 quarantined; outage 53 = 25 + 28; **unaccounted 0**. Gold marks 2026-12-18 `INCOMPLETE_SOURCE` (SOUTH 47 readings).
Say the test result: 42 of 42 injected faults detected with exact counts (T3). Mention honestly that our first run failed loudly on a
malformed line, and we fixed it and turned platform auto-retry off.

**3:15-4:00 - Human in the loop.** Ops console (or notebook 06): open one exception, show the reason, raw record and proposed fix.
Approve the region fix for 3 records -> next update puts them in Silver as `REPLAYED`, quarantine shows RESOLVED with approver and time;
the 4th (pending) is not in Silver; nothing deleted (103 quarantine rows remain).

**4:00-4:40 - ML and AI.** Anomaly table: EAST ranks #1 (risk 0.584 vs 0.538). Say: the naive baseline also ranks it #1 - we report that
instead of over-claiming. AI incident: read the summary, then show the evidence string next to it; every number is in the evidence
(T6). Note the cap: 16 calls in total. Then open the app's Exception Queue: the AI triage panel (advisory; the human still approves).

**4:40-5:00 - Proof.** Show `de45_test_results`: **all audit tests PASS**, including re-trigger idempotency and the forced-failure run where
tasks 03 and 04 show UPSTREAM_FAILED. Close: "Contracts are code, bad data never reaches consumers, and every decision is auditable."

## Things not to claim
* That the Isolation Forest beats a simple rule (it does not on this data).
* That the approvals were made by a real reviewer (the 3 demo approvals are safe-test approvals).
* That revenue at risk is a billing figure (assumed tariff 0.15 USD/kWh).
