"""ai_reporter - evidence-grounded AI incident explanation (budget-capped, with deterministic fallback).

* Evidence string is assembled ONLY from platform tables.
* The prompt forbids any number not present in the evidence; the answer is then CHECKED:
  every number in the response must appear in the evidence (grounding test).
* Hard cap on model calls (de45_ai_call_log). If the model is unavailable or ungrounded the
  pipeline does NOT fail: a rule-based explanation from the same facts is stored instead,
  tagged source=RULE_BASED_FALLBACK (a failed AI endpoint is a downstream dependency, not a data issue).
"""
from __future__ import annotations

import json
import re
import uuid

import audit_logger as al
from common import fq, sql_str

NUM = re.compile(r"\d+(?:\.\d+)?")


def numbers_in(text: str) -> set[str]:
    out = set()
    for n in NUM.findall(text or ""):
        if "." in n:
            n = n.rstrip("0").rstrip(".")
        out.add(n)
    return out


def collect_facts(spark, run_id: str, contracts: dict) -> dict:
    q = lambda s: [r.asDict() for r in spark.sql(s).collect()]            # noqa: E731
    tariff = contracts["policy"]["tariff_usd_per_kwh"]
    focus = q(f"""SELECT batch_id FROM (SELECT batch_id, sum(quarantined_rows) q FROM {fq('de45_gold_recon')} GROUP BY 1)
                  ORDER BY (q > 0) DESC, batch_id DESC LIMIT 1""")
    fb = focus[0]["batch_id"] if focus else None
    f = {"run_id": run_id, "focus_batch": fb}
    f["recon"] = q(f"""SELECT feed, batch_id, source_rows, published_clean_rows, quarantined_rows, unaccounted_rows, recon_status,
                              row_band_status, freshness_status FROM {fq('de45_gold_recon')} WHERE batch_id = {sql_str(fb)} ORDER BY feed""")
    f["violations"] = q(f"""SELECT feed, rule_name, field, severity, sum(record_count) n FROM {fq('de45_violations')}
                            WHERE batch_id = {sql_str(fb)} GROUP BY 1,2,3,4 ORDER BY n DESC, rule_name LIMIT 14""")
    f["open_quarantine"] = q(f"SELECT count(*) n FROM {fq('de45_quarantine')} WHERE status = 'OPEN'")[0]["n"]
    f["mismatch_batches"] = q(f"SELECT count(*) n FROM {fq('de45_gold_recon')} WHERE recon_status <> 'BALANCED'")[0]["n"]
    f["anomalies"] = q(f"""SELECT region, ops_date, risk_score, risk_rank, top_feature, kwh_z, voltage_z, reading_count_z, outage_z
                           FROM {fq('de45_anomaly_scores')} ORDER BY risk_score DESC LIMIT 2""")
    f["tasks"] = q(f"""SELECT task, status, failure_class, rows_in, rows_pass, rows_quarantined FROM {fq('de45_pipeline_runs')}
                       WHERE run_id = {sql_str(run_id)} AND task <> '04_ai_incident_report' ORDER BY task""")
    f["impact"] = q(f"""SELECT count(*) AS readings_rejected,
        round({tariff} * sum(CASE WHEN try_cast(get_json_object(payload, '$.kwh') AS DOUBLE) BETWEEN 0 AND 100
                                  THEN try_cast(get_json_object(payload, '$.kwh') AS DOUBLE) ELSE 0 END), 2) AS est_revenue_at_risk_usd
        FROM {fq('de45_quarantine')} WHERE feed = 'FEED-A' AND status = 'OPEN' AND batch_id = {sql_str(fb)}""")
    f["expectations"] = q(f"""SELECT dataset, expectation, failed_records FROM {fq('de45_expectation_metrics')}
        WHERE failed_records > 0 AND update_id = (SELECT update_id FROM {fq('de45_expectation_metrics')} ORDER BY logged_at DESC LIMIT 1)
        ORDER BY failed_records DESC LIMIT 4""")
    f["tariff"] = tariff
    return f


def render_evidence(f: dict) -> str:
    L = [f"RUN {f['run_id']}; focus batch {f['focus_batch']}."]
    for t in f["tasks"]:
        L.append(f"TASK {t['task']}: {t['status']} rows_in={t['rows_in']} rows_pass={t['rows_pass']} rows_quarantined={t['rows_quarantined']}"
                 + (f" failure_class={t['failure_class']}" if t["failure_class"] else ""))
    for r in f["recon"]:
        L.append(f"RECON {r['feed']} {r['batch_id']}: source_rows={r['source_rows']} published={r['published_clean_rows']} "
                 f"quarantined={r['quarantined_rows']} unaccounted={r['unaccounted_rows']} status={r['recon_status']} "
                 f"row_band={r['row_band_status']} freshness={r['freshness_status']}")
    for v in f["violations"]:
        L.append(f"VIOLATION {v['feed']} {v['rule_name']} field={v['field']} severity={v['severity']} records={v['n']}")
    L.append(f"OPEN_QUARANTINE total={f['open_quarantine']}; batches_with_recon_mismatch={f['mismatch_batches']}")
    for a in f["anomalies"]:
        L.append(f"ANOMALY region={a['region']} date={a['ops_date']} risk_score={a['risk_score']} rank={a['risk_rank']} "
                 f"top_feature={a['top_feature']} kwh_z={a['kwh_z']} voltage_z={a['voltage_z']} "
                 f"reading_count_z={a['reading_count_z']} outage_z={a['outage_z']}")
    for x in f["expectations"]:
        L.append(f"EXPECTATION {x['dataset']}.{x['expectation']} failed_records={x['failed_records']}")
    for i in f["impact"]:
        if not i["readings_rejected"]:
            continue
        L.append(f"BUSINESS_IMPACT readings_rejected={i['readings_rejected']} est_revenue_at_risk_usd={i['est_revenue_at_risk_usd']} "
                 f"(assumed tariff {f['tariff']} USD/kWh)")
    return "\n".join(L)


def fallback_incident(f: dict) -> dict:
    top = f["violations"][0] if f["violations"] else None
    q = sum(r["quarantined_rows"] for r in f["recon"])
    s = (f"Batch {f['focus_batch']} had {q} records quarantined across the feeds"
         + (f"; the largest violation group is {top['rule_name']} on {top['field']} ({top['n']} records)." if top else "."))
    if f["mismatch_batches"] == 0:
        s += " Row conservation holds: no unaccounted rows."
    return {"incident_summary": s, "root_cause": "Source-data contract violations (see VIOLATION lines); no pipeline fault recorded.",
            "recommended_next_action": "Review the exception queue, request corrected data from the producer and approve safe replays.",
            "confidence": "MEDIUM"}


def _calls_used(spark) -> int:
    return spark.sql(f"SELECT count(*) n FROM {fq('de45_ai_call_log')}").collect()[0]["n"]


def _log_call(spark, model, purpose, run_id, status):
    spark.sql(f"INSERT INTO {fq('de45_ai_call_log')} VALUES ({sql_str(uuid.uuid4().hex)}, current_timestamp(), "
              f"{sql_str(model)}, {sql_str(purpose)}, {sql_str(run_id)}, {sql_str(status)})")


PROMPT = """You are a data-platform incident analyst for a utilities company.
Write an incident note using ONLY the EVIDENCE below.
HARD RULES: (1) Every number you write must appear verbatim in the EVIDENCE - do not calculate, round, sum or invent numbers.
(2) Name the likely failure class: SOURCE_DATA vs TRANSIENT_TECHNICAL vs DOWNSTREAM_DEPENDENCY.
(3) If evidence is insufficient, say so. Return ONLY a raw JSON object (no markdown, no code fence) with keys:
incident_summary (max 3 sentences, under 70 words), root_cause (under 60 words), recommended_next_action (under 60 words),
confidence (LOW|MEDIUM|HIGH). Be concise: cite only the 4-6 most important numbers.

EVIDENCE:
{evidence}
{extra}"""


def _ask(spark, model, prompt):
    m = model.replace("'", "")                       # model name comes from contracts.yaml, never from user input
    try:
        r = spark.sql(f"SELECT ai_query('{m}', :p, modelParameters => named_struct('max_tokens', 3000)) AS r",
                      args={"p": prompt}).collect()[0]["r"]
    except Exception as e:  # noqa: BLE001
        if "modelParameters" not in str(e) and "named_struct" not in str(e):
            raise
        r = spark.sql(f"SELECT ai_query('{m}', :p) AS r", args={"p": prompt}).collect()[0]["r"]
    return r


def generate_incident(spark, contracts: dict, run_id: str) -> dict:
    pol = contracts["policy"]
    facts = collect_facts(spark, run_id, contracts)
    evidence = render_evidence(facts)
    ev_nums = numbers_in(evidence)
    model, cap = pol["ai_model"], pol["ai_call_hard_cap"]
    result, source, ungrounded, note = None, "RULE_BASED_FALLBACK", [], ""
    extra = ""
    for attempt in (1, 2):
        if _calls_used(spark) >= cap:
            note = f"AI call cap ({cap}) reached"
            break
        try:
            _log_call(spark, model, f"incident attempt {attempt}", run_id, "REQUESTED")
            raw = _ask(spark, model, PROMPT.format(evidence=evidence, extra=extra))
            clean = re.sub(r"```(?:json)?", "", raw or "")          # tolerate a markdown fence around the JSON
            m = re.search(r"\{.*\}", clean, re.S)
            if m is None:
                raise ValueError(f"model reply had no complete JSON object (len={len(raw or '')}); tail={str(raw)[-160:]!r}")
            cand = json.loads(m.group(0))
            text = " ".join(str(cand.get(k, "")) for k in ("incident_summary", "root_cause", "recommended_next_action"))
            ungrounded = sorted(numbers_in(text) - ev_nums)
            if not ungrounded:
                result, source = cand, "AI_GROUNDED"
                break
            extra = f"\nYour previous answer used numbers not present in EVIDENCE: {ungrounded}. Rewrite using ONLY evidence numbers."
            note = f"attempt {attempt} ungrounded: {ungrounded}"
        except Exception as e:  # noqa: BLE001
            note = f"AI unavailable: {type(e).__name__}: {str(e)[:200]}"
            al.raise_alert(spark, run_id, "LOW", "AI_ENDPOINT_UNAVAILABLE", note, failure_class=al.DOWNSTREAM)
            break
    if result is None:
        result = fallback_incident(facts)
        ungrounded = []
    row = {"incident_id": uuid.uuid4().hex[:12], "run_id": run_id, "source": source, **result, "evidence": evidence,
           "model": model if source == "AI_GROUNDED" else None, "grounded": True, "ungrounded_numbers": ungrounded, "note": note}
    spark.sql(f"""INSERT INTO {fq('de45_incidents')} SELECT {sql_str(row['incident_id'])}, {sql_str(run_id)}, current_timestamp(),
        {sql_str(source)}, {sql_str(row['incident_summary'])}, {sql_str(str(row['root_cause']))},
        {sql_str(str(row['recommended_next_action']))}, {sql_str(str(row.get('confidence')))}, {sql_str(evidence)},
        {sql_str(row['model'])}, true, CAST(array() AS ARRAY<STRING>)""")
    return row
