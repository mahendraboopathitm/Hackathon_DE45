# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 9 - Self-audit T1..T10 (DE-045)
# MAGIC Every check queries the live platform tables and writes PASS/FAIL + evidence to `de45_test_results`.
# MAGIC Run AFTER: batches B001-B003 loaded, fault batch B004 run through the job, replay applied, and one forced-failure job run
# MAGIC (`force_fail_task=02b_violations_logger`). Nothing here is hard-coded to pass.

# COMMAND ----------

import os, sys, json, random, uuid, datetime as dt
sys.path.insert(0, os.path.abspath("../src"))
import common, ai_reporter, pipeline_ops as po
q = common.fq
CONTRACTS = common.load_contracts()
RUN_AT = dt.datetime.utcnow()
RESULTS, REPORT = [], []

def sql(s):
    return [r.asDict() for r in spark.sql(s).collect()]

def check(tid, name, fn):
    try:
        ok, detail = fn()
    except Exception as e:  # noqa: BLE001
        ok, detail = False, f"EXCEPTION {type(e).__name__}: {str(e)[:400]}"
    RESULTS.append((tid, name, "PASS" if ok else "FAIL", detail[:3500], RUN_AT))
    REPORT.append(f"[{'PASS' if ok else 'FAIL'}] {tid} {name}\n{detail}\n")

# COMMAND ----------
# T1 - row conservation per batch: bronze = silver(non-replayed) + quarantine

def t1():
    rows = []
    for feed, cfg in CONTRACTS["feeds"].items():
        k = cfg["key"]
        rows += sql(f"""
          SELECT '{feed}' feed, b.batch_id, b.n bronze, coalesce(s.n,0) silver_clean, coalesce(x.n,0) quarantine,
                 coalesce(x.r,0) replayed_from_quarantine, b.n - coalesce(s.n,0) - coalesce(x.n,0) unaccounted
          FROM (SELECT batch_id, count(*) n FROM {q('de45_bronze_'+k)} GROUP BY 1) b
          LEFT JOIN (SELECT batch_id, count(*) n FROM {q('de45_silver_'+k)} WHERE quality_flag <> 'REPLAYED' GROUP BY 1) s USING (batch_id)
          LEFT JOIN (SELECT batch_id, count(*) n, sum(CASE WHEN status='RESOLVED' THEN 1 ELSE 0 END) r
                     FROM {q('de45_quarantine')} WHERE feed='{feed}' GROUP BY 1) x USING (batch_id) ORDER BY 2""")
    ok = all(r["unaccounted"] == 0 for r in rows) and len(rows) >= 8
    gold = sql(f"SELECT count(*) n FROM {q('de45_gold_recon')} WHERE recon_status <> 'BALANCED'")[0]["n"]
    txt = "\n".join(f"  {r['feed']} {r['batch_id']}: bronze={r['bronze']} = silver {r['silver_clean']} + quarantine {r['quarantine']} "
                    f"(of which replayed->silver {r['replayed_from_quarantine']}) | unaccounted={r['unaccounted']}" for r in rows)
    return ok and gold == 0, txt + f"\n  gold_recon rows not BALANCED: {gold}"
check("T1", "row conservation per batch", t1)

# COMMAND ----------
# T2 - idempotency: re-trigger the pipeline, nothing may change

def snap():
    return sql(f"""SELECT (SELECT count(*) FROM {q('de45_bronze_meter')}) bm, (SELECT count(*) FROM {q('de45_bronze_outage')}) bo,
        (SELECT count(*) FROM {q('de45_silver_meter')}) sm, (SELECT count(*) FROM {q('de45_silver_outage')}) so,
        (SELECT count(*) FROM {q('de45_quarantine')}) q, (SELECT count(*) FROM {q('de45_violations')}) v,
        (SELECT count(*) - count(DISTINCT meter_id, reading_ts) FROM {q('de45_silver_meter')}) dup_m,
        (SELECT count(*) - count(DISTINCT event_id) FROM {q('de45_silver_outage')}) dup_o""")[0]

def t2():
    w = po.client(); pid = po.find_pipeline_id(w)
    a = snap(); res = po.run_update(w, pid); b = snap()
    ok = a == b and b["dup_m"] == 0 and b["dup_o"] == 0 and res["state"] == "COMPLETED"
    return ok, f"  update {res['update_id'][:8]} {res['state']} in {res['seconds']}s\n  before={a}\n  after ={b}\n  duplicate published rows: meter={b['dup_m']} outage={b['dup_o']}"
check("T2", "idempotency (re-trigger -> 0 new/duplicate rows)", t2)

# COMMAND ----------
# T3 - every contract rule fired in B004, and every injected fault matches its label count

def t3():
    fired = {(r["feed"], r["rule_name"], r["field"]): r["n"] for r in sql(
        f"SELECT feed, rule_name, field, sum(record_count) n FROM {q('de45_violations')} WHERE batch_id='B004' GROUP BY 1,2,3")}
    need = []
    for feed, cfg in CONTRACTS["feeds"].items():
        need += [(feed, "not_null", c) for c in cfg["not_null"]]
        need += [(feed, "range", c) for c in cfg.get("range_rules", {})]
        need += [(feed, "allowed_values", c) for c in cfg.get("allowed_values", {})]
        need += [(feed, "pattern", c) for c in cfg.get("patterns", {})]
        need += [(feed, "type_cast", c) for c, t in cfg["schema"].items() if t != "string" and c in ("kwh","voltage","reading_ts","duration_min","start_ts")]
        need += [(feed, "future_timestamp", cfg["timestamp_field"]), (feed, "unique_key", ",".join(cfg["unique_key"])),
                 (feed, "published_duplicate", ",".join(cfg["business_key"])), (feed, "published_conflict", ",".join(cfg["business_key"])),
                 (feed, "freshness_lag", "*"), (feed, "control_total_mismatch", "*"), (feed, "row_band", "*"), (feed, "schema_extra_column", "*")]
    need += [("FEED-A", "schema_missing_column", "voltage"), ("FEED-B", "schema_missing_column", "cause"), ("FEED-B", "malformed_record", "*")]
    missing = [n for n in need if n not in fired]
    labels = sql(f"SELECT feed, expected_rule, field, sum(expected_rows) n FROM {q('de45_fault_labels')} WHERE batch_id='B004' GROUP BY 1,2,3")
    diff = [(l["feed"], l["expected_rule"], l["field"], int(l["n"]), int(fired.get((l["feed"], l["expected_rule"], l["field"]), 0)))
            for l in labels if int(fired.get((l["feed"], l["expected_rule"], l["field"]), 0)) != int(l["n"])]
    txt = f"  contract rules required: {len(set(need))}, fired in B004: {len(set(need)) - len(missing)}; missing: {missing}\n"
    txt += f"  injected fault labels: {len(labels)}; label-vs-detected mismatches: {diff}"
    return not missing and not diff and len(labels) >= 40, txt
check("T3", "every contract rule fired + every injected fault detected with exact count", t3)

# COMMAND ----------
# T4 - freshness flagged the late batch (and only it)

def t4():
    rows = sql(f"SELECT feed, batch_id, freshness_status, row_band_status FROM {q('de45_gold_recon')} ORDER BY feed, batch_id")
    stale = {(r["feed"], r["batch_id"]) for r in rows if r["freshness_status"] == "STALE"}
    lag = sql(f"SELECT feed, batch_id, offending_value FROM {q('de45_violations')} WHERE rule_name='freshness_lag' ORDER BY feed, batch_id")
    gold = sql(f"SELECT data_quality_status s, count(*) n FROM {q('de45_gold_daily_ops')} WHERE ops_date = '2026-12-18' GROUP BY 1")
    ok = stale == {("FEED-A", "B004"), ("FEED-B", "B004")} and len(lag) >= 2
    return ok, f"  STALE batches: {sorted(stale)} (B001-B003 FRESH)\n  freshness violations: {lag}\n  gold status on fault day: {gold}"
check("T4", "freshness flags the late batch", t4)

# COMMAND ----------
# T5 - ML honesty: seeded outlier in top-3, metrics + naive baseline + stability shown

def t5():
    m = {r["metric"]: r["value"] for r in sql(f"SELECT metric, value FROM {q('de45_anomaly_eval')} WHERE model_version = (SELECT model_version FROM {q('de45_anomaly_scores')} ORDER BY scored_at DESC LIMIT 1)")}
    top = sql(f"SELECT region, ops_date, risk_rank, round(risk_score,4) risk, top_feature FROM {q('de45_anomaly_scores')} WHERE ops_date = '2026-12-17' ORDER BY risk_rank")
    ok = m.get("known_outlier_in_top3") == 1.0 and m.get("seed_stability_worst_rank_of_7", 99) <= 3
    note = ("  HONEST NOTE: the naive max|z| baseline also ranks the outlier #{} - on this single, very large planted anomaly the Isolation Forest is not "
            "better than a simple rule; precision@5 is capped at {} (1 positive in 5 slots). Small-sample demonstration, not a production claim.").format(
            int(m.get("baseline_maxabsz_rank", -1)), m.get("precision_at_5_ceiling"))
    return ok, "  metrics: " + json.dumps(m) + "\n  ranking on labelled day: " + json.dumps(top, default=str) + "\n" + note
check("T5", "ML honesty (outlier top-3 + metrics)", t5)

# COMMAND ----------
# T6 - AI grounding: every number in the incident text exists in its evidence; spot-check 3

def t6():
    r = sql(f"SELECT incident_id, source, model, incident_summary, root_cause, recommended_next_action, evidence FROM {q('de45_incidents')} WHERE source='AI_GROUNDED' AND evidence LIKE '%focus batch B004%' ORDER BY created_at DESC LIMIT 1")
    if not r:
        return False, "  no AI_GROUNDED incident for the fault batch B004 (focus batch) stored"
    r = r[0]
    text = " ".join(str(r[k]) for k in ("incident_summary", "root_cause", "recommended_next_action"))
    nums, ev = ai_reporter.numbers_in(text), ai_reporter.numbers_in(r["evidence"])
    ungrounded = sorted(nums - ev)
    random.seed(45)
    spot = random.sample(sorted(n for n in nums if len(n) > 2), min(3, len([n for n in nums if len(n) > 2])))
    lines = []
    for n in spot:
        ln = next((l for l in r["evidence"].split("\n") if n in l), "")
        lines.append(f"    {n}  <-  {ln[:150]}")
    calls = sql(f"SELECT count(*) n FROM {q('de45_ai_call_log')}")[0]["n"]
    ok = not ungrounded and len(nums) > 3 and r["model"] == CONTRACTS["policy"]["ai_model"] and calls <= CONTRACTS["policy"]["ai_call_hard_cap"]
    return ok, (f"  incident {r['incident_id']} model={r['model']}; numbers in text={len(nums)}, ungrounded={ungrounded}\n"
                f"  spot-check (3 random numbers -> evidence line):\n" + "\n".join(lines) + f"\n  model calls used: {calls} of {CONTRACTS['policy']['ai_call_hard_cap']}")
check("T6", "AI grounding (incident numbers subset of evidence)", t6)

# COMMAND ----------
# T7 - traceability: file -> bronze row -> violation -> quarantine reason -> silver (if approved)

def trace(status):
    cand = sql(f"""SELECT feed, bronze_row_id, batch_id, source_file_name, violation_reason, rules, status, payload
                   FROM {q('de45_quarantine')} WHERE status = '{status}' AND feed = 'FEED-A' ORDER BY md5(bronze_row_id) LIMIT 1""")
    if not cand:
        return False, f"  no {status} quarantined record"
    c = cand[0]
    man = sql(f"SELECT file_name, declared_rows, substr(sha256,1,12) sha FROM {q('de45_batch_manifest')} WHERE batch_id='{c['batch_id']}' AND file_name='{c['source_file_name']}'")
    chk = sql(f"SELECT source_file_name, meter_id, reading_ts, kwh, voltage, region, size(violations) nv FROM {q('de45_meter_checked')} WHERE bronze_row_id='{c['bronze_row_id']}'")
    brz = sql(f"SELECT count(*) n FROM {q('de45_bronze_meter')} WHERE source_file_name='{c['source_file_name']}' AND batch_id='{c['batch_id']}'")[0]["n"]
    viol = [r["rule_name"] + ":" + r["field"] for r in sql(f"SELECT rule_name, field FROM {q('de45_violations')} WHERE batch_id='{c['batch_id']}' AND source_file='{c['source_file_name']}' AND scope='RECORD'")]
    rules_in_log = all(x in viol for x in (c["rules"] or []))
    sil = sql(f"SELECT meter_id, region, quality_flag FROM {q('de45_silver_meter')} WHERE bronze_row_id='{c['bronze_row_id']}'")
    ok = bool(man) and bool(chk) and brz > 0 and rules_in_log and (len(sil) == 1 if status == "RESOLVED" else len(sil) == 0)
    txt = (f"  [{status}] 1) source file {c['source_file_name']} (manifest: {man[0] if man else None})\n"
           f"      2) bronze row: file has {brz} bronze rows; checked row {chk[0] if chk else None}\n"
           f"      3) violation log entries for this file/batch include all of {c['rules']}: {rules_in_log}\n"
           f"      4) quarantine reason: {c['violation_reason']}\n"
           f"      5) silver row: {sil if sil else 'none (not approved - correctly absent)'}")
    return ok, txt

def t7():
    a, ta = trace("OPEN"); b, tb = trace("RESOLVED")
    return a and b, ta + "\n" + tb
check("T7", "traceability end to end", t7)

# COMMAND ----------
# T8 - event-log sanity: runs, expectation metrics, and the batch-4 failure/quarantine evidence

def t8():
    ups = sql(f"""SELECT count(DISTINCT origin.update_id) n FROM event_log(TABLE({q('de45_bronze_meter')})) WHERE event_type='create_update'""")[0]["n"]
    exp = sql(f"""SELECT regexp_extract(dataset,'[^.]+$',0) dataset, expectation, passed_records passed, failed_records failed
                   FROM {q('de45_expectation_metrics')} WHERE dataset LIKE '%bronze_meter' AND failed_records > 0
                   ORDER BY logged_at DESC LIMIT 2""")
    drift = sum(r["failed"] for r in sql(f"SELECT failed_records failed FROM {q('de45_expectation_metrics')} WHERE expectation='bronze_no_schema_drift'"))
    silver_fail = sql(f"SELECT coalesce(sum(failed_records),0) n FROM {q('de45_expectation_metrics')} WHERE dataset LIKE '%silver%'")[0]["n"]
    loud = sql(f"""SELECT count(DISTINCT origin.update_id) n FROM event_log(TABLE({q('de45_bronze_outage')}))
                   WHERE level='ERROR' AND message LIKE '%failed an expectation check%'""")[0]["n"]
    ok = ups >= 5 and drift > 0 and silver_fail == 0 and loud >= 1
    return ok, (f"  pipeline updates recorded: {ups}\n  bronze_meter expectations that recorded failures (ALERT policy, rows kept as evidence): {exp}\n"
                f"  bronze_no_schema_drift failed records across updates (B004 drift evidence, ALERT policy): {drift}\n"
                f"  silver expectation failures (must be 0, silver only holds valid rows): {silver_fail}\n"
                f"  updates that FAILED LOUDLY on the FAIL-policy expectation (first B004 attempt: malformed JSON misread as wrong-feed): {loud}")
check("T8", "event-log sanity incl. batch-4 failure/quarantine evidence", t8)

# COMMAND ----------
# T9 - chain discipline: real timings; forced failure stops downstream; no AI call after it

def t9():
    bad = sql(f"""SELECT count(*) n FROM {q('de45_pipeline_runs')} WHERE status='SUCCESS' AND (started_at IS NULL OR finished_at IS NULL OR duration_s IS NULL OR duration_s <= 0 OR finished_at < started_at)""")[0]["n"]
    ok_rows = sql(f"SELECT count(*) n, count(DISTINCT task) tasks FROM {q('de45_pipeline_runs')} WHERE status='SUCCESS'")[0]
    f = sql(f"""SELECT job_run_id, task, failure_class, error_msg, started_at FROM {q('de45_pipeline_runs')}
                WHERE status='FAILED' AND error_msg LIKE '%FORCED FAILURE%' ORDER BY started_at DESC LIMIT 1""")
    if not f:
        return False, "  no forced-failure run found - run the job with force_fail_task=02b_violations_logger first"
    f = f[0]
    logged_after = sql(f"SELECT task FROM {q('de45_pipeline_runs')} WHERE job_run_id='{f['job_run_id']}' ORDER BY started_at")
    ai_after = sql(f"SELECT count(*) n FROM {q('de45_ai_call_log')} WHERE run_id LIKE '%{f['job_run_id']}%'")[0]["n"]
    states = {}
    try:
        from databricks.sdk import WorkspaceClient
        run = WorkspaceClient().jobs.get_run(int(f["job_run_id"]))
        states = {t.task_key: (t.state.result_state.value if t.state and t.state.result_state else str(t.state.life_cycle_state)) for t in run.tasks}
    except Exception as e:  # noqa: BLE001
        states = {"sdk_error": str(e)[:150]}
    down = [states.get("03_ml_anomaly_scoring"), states.get("04_ai_incident_report")]
    ok = bad == 0 and ok_rows["tasks"] >= 5 and f["failure_class"] and [t["task"] for t in logged_after] == ["02_run_pipeline_update", "02b_violations_logger"] \
         and all(d == "UPSTREAM_FAILED" for d in down) and ai_after == 0
    return ok, (f"  SUCCESS task rows: {ok_rows['n']} across {ok_rows['tasks']} tasks; rows with missing/invalid timings: {bad}\n"
                f"  forced failure: job_run {f['job_run_id']} task {f['task']} failure_class={f['failure_class']}: {str(f['error_msg'])[:120]}\n"
                f"  tasks that logged in that run: {[t['task'] for t in logged_after]}\n  job-run task states: {states}\n  AI calls made by the failed job run (run_id contains {f['job_run_id']}): {ai_after}")
check("T9", "chain discipline (forced failure stops downstream)", t9)

# COMMAND ----------
# T10 - AI fix triage: model-written, grounded, closed action list, advisory only (writes nothing but its own table)

def t10():
    import re
    import ai_triage
    rows = sql(f"""SELECT * FROM {q('de45_ai_fix_suggestions')}
                   WHERE run_id = (SELECT run_id FROM {q('de45_ai_fix_suggestions')} ORDER BY created_at DESC LIMIT 1)""")
    if not rows:
        return False, "  no AI triage run stored"
    ai = [r for r in rows if r["source"] == "AI_GROUNDED"]
    ev = ai_reporter.numbers_in(rows[0]["evidence"])
    ungrounded = sorted({n for r in ai for n in ai_reporter.numbers_in(f"{r['suggestion']} {r['rationale']}")} - ev)
    bad_action = [r["rule_name"] for r in rows if r["action_class"] not in ai_triage.ACTIONS]
    bad_replay = [r["rule_name"] for r in rows if r["action_class"] == "REVIEW_REPLAY_PROPOSAL" and not r["replayable_proposals"]]
    pend_rp = sql(f"SELECT count(*) n FROM {q('de45_quarantine_approvals')} WHERE replayable AND status = 'PENDING'")[0]["n"]
    shown_rp = sum(r["replayable_proposals"] for r in rows)
    open_q = sql(f"SELECT count(*) n FROM {q('de45_quarantine')} WHERE status='OPEN'")[0]["n"]
    covered = sum(r["open_records"] for r in rows)
    src = open(os.path.abspath("../src/ai_triage.py"), encoding="utf-8").read()
    writes = sorted(set(re.findall(r"(?:INSERT INTO|UPDATE|DELETE FROM|MERGE INTO)\s*\{fq\('([a-z0-9_]+)'\)\}", src)))
    calls = sql(f"SELECT count(*) n FROM {q('de45_ai_call_log')}")[0]["n"]
    cap = CONTRACTS["policy"]["ai_call_hard_cap"]
    ok = (len(ai) > 0 and not ungrounded and not bad_action and not bad_replay and shown_rp == pend_rp and covered == open_q
          and writes == ["de45_ai_fix_suggestions"] and calls <= cap)
    return ok, (f"  latest triage run: {len(rows)} groups, {len(ai)} model-written (AI_GROUNDED), {len(rows) - len(ai)} rule-based fallback\n"
                f"  ungrounded numbers in model text: {ungrounded}; actions outside the closed list: {bad_action}; replay advice with no proposal: {bad_replay}\n"
                f"  replayable proposals shown {shown_rp} == pending replayable in approvals {pend_rp}; records covered {covered} == open quarantine {open_q}\n"
                f"  tables written by ai_triage.py: {writes} (advisory: never quarantine, approvals or Silver); model calls used {calls} of {cap}")
check("T10", "AI fix triage (grounded, closed actions, advisory only)", t10)

# COMMAND ----------

df = spark.createDataFrame(RESULTS, "test_id string, test_name string, status string, detail string, run_at timestamp")
df.selectExpr("concat(test_id, '-', date_format(run_at,'yyyyMMddHHmmss')) test_id", "test_name", "status", "detail", "run_at").write.mode("append").saveAsTable(q("de45_test_results"))
passed = sum(1 for r in RESULTS if r[2] == "PASS")
summary = f"SELF-AUDIT: {passed}/{len(RESULTS)} PASS\n\n" + "\n".join(REPORT)
print(summary)
dbutils.notebook.exit(summary)
