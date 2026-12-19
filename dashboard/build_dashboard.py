"""Builds dashboard/de45_ops_dashboard.lvdash.json (Lakeview) from SQL datasets over the platform tables.
Pages: 1 Pipeline & data-quality health | 2 Affected records & business impact | 3 Anomalies & AI incident."""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from common import CATALOG, SCHEMA

T = lambda n: f"{CATALOG}.{SCHEMA}.{n}"
TARIFF = 0.15

DS = {
 "kpi": ("KPIs", f"""SELECT
  (SELECT count(*) FROM {T('de45_bronze_meter')}) + (SELECT count(*) FROM {T('de45_bronze_outage')}) AS source_rows,
  (SELECT count(*) FROM {T('de45_silver_meter')}) + (SELECT count(*) FROM {T('de45_silver_outage')}) AS published_rows,
  (SELECT count(*) FROM {T('de45_quarantine')} WHERE status='OPEN') AS open_quarantine,
  (SELECT count(*) FROM {T('de45_quarantine')} WHERE status='RESOLVED') AS resolved_quarantine,
  (SELECT count(*) FROM {T('de45_gold_recon')} WHERE recon_status <> 'BALANCED') AS unbalanced_batches,
  (SELECT count(*) FROM {T('de45_quarantine_approvals')} WHERE status='PENDING') AS pending_approvals"""),
 "ledger": ("Contract ledger", f"""SELECT concat(batch_id, ' ', replace(feed,'FEED-','')) AS batch_feed, kind, n AS row_count FROM (
  SELECT feed, batch_id, 'published' AS kind, published_clean_rows AS n FROM {T('de45_gold_recon')}
  UNION ALL SELECT feed, batch_id, 'quarantined', quarantined_rows - replayed_rows FROM {T('de45_gold_recon')}
  UNION ALL SELECT feed, batch_id, 'replayed', replayed_rows FROM {T('de45_gold_recon')}) ORDER BY batch_id, feed, kind"""),
 "recon": ("Row conservation per batch", f"""SELECT feed, batch_id, source_rows, published_clean_rows, quarantined_rows, replayed_rows,
  unaccounted_rows, recon_status, row_band_status, freshness_status FROM {T('de45_gold_recon')} ORDER BY batch_id, feed"""),
 "runs": ("Task run log", f"""SELECT date_format(started_at,'MM-dd HH:mm:ss') AS started, task, status, failure_class,
  rows_in, rows_pass, rows_quarantined, round(duration_s,1) AS duration_s, substr(error_msg,1,120) AS error
  FROM {T('de45_pipeline_runs')} ORDER BY started_at DESC LIMIT 25"""),
 "viol": ("Violations by rule", f"""SELECT batch_id, feed, rule_name, field, severity, sum(record_count) AS records
  FROM {T('de45_violations')} GROUP BY ALL ORDER BY batch_id DESC, records DESC"""),
 "viol_rule": ("Violated records by rule (ERROR)", f"""SELECT rule_name, sum(record_count) AS records FROM {T('de45_violations')}
  WHERE severity='ERROR' GROUP BY rule_name ORDER BY records DESC"""),
 "quar": ("Open exceptions", f"""SELECT q.feed, q.batch_id, q.source_file_name, q.violation_reason, q.status, a.status AS approval_status,
  get_json_object(a.proposed_fix,'$.action') AS proposed_action FROM {T('de45_quarantine')} q
  LEFT JOIN {T('de45_quarantine_approvals')} a USING (bronze_row_id) ORDER BY (q.status='OPEN') DESC, q.batch_id DESC LIMIT 100"""),
 "impact": ("Business impact by region-day", f"""SELECT ops_date, region, reading_count, received_readings, quarantined_readings,
  round(total_kwh,1) AS published_kwh, data_quality_status FROM {T('de45_gold_daily_ops')} ORDER BY ops_date DESC, region"""),
 "revenue": ("Revenue at risk (assumed tariff)", f"""SELECT batch_id, count(*) AS readings_rejected,
  round({TARIFF} * sum(CASE WHEN try_cast(get_json_object(payload,'$.kwh') AS DOUBLE) BETWEEN 0 AND 100
        THEN try_cast(get_json_object(payload,'$.kwh') AS DOUBLE) ELSE 0 END), 2) AS est_revenue_at_risk_usd
  FROM {T('de45_quarantine')} WHERE feed='FEED-A' AND status='OPEN' GROUP BY batch_id ORDER BY batch_id"""),
 "anom": ("Anomaly risk", f"""SELECT ops_date, region, risk_rank, risk_score, top_feature, model_version
  FROM {T('de45_anomaly_scores')} ORDER BY risk_score DESC LIMIT 10"""),
 "inc": ("Latest AI incident", f"""SELECT date_format(created_at,'MM-dd HH:mm') AS created, source, confidence, incident_summary,
  root_cause, recommended_next_action FROM {T('de45_incidents')} ORDER BY created_at DESC LIMIT 1"""),
}

def ds(): return [{"name": k, "displayName": v[0], "queryLines": [v[1]]} for k, v in DS.items()]

def fields(cols): return [{"name": c, "expression": f"`{c}`"} for c in cols]

def counter(name, dataset, col, title, x, y, w=2, h=3):
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {"datasetName": dataset, "fields": fields([col]), "disaggregated": True}}],
            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": col, "displayName": col}}, "frame": {"title": title, "showTitle": True}}},
            "position": {"x": x, "y": y, "width": w, "height": h}}

def table(name, dataset, cols, title, x, y, w, h):
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {"datasetName": dataset, "fields": fields(cols), "disaggregated": True}}],
            "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": c, "displayName": c} for c in cols]}, "frame": {"title": title, "showTitle": True}}},
            "position": {"x": x, "y": y, "width": w, "height": h}}

def bar(name, dataset, xc, yc, title, x, y, w, h):
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {"datasetName": dataset, "fields": [{"name": xc, "expression": f"`{xc}`"}, {"name": yc, "expression": f"`{yc}`"}], "disaggregated": True}}],
            "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": xc, "scale": {"type": "categorical"}, "displayName": xc},
                     "y": {"fieldName": yc, "scale": {"type": "quantitative"}, "displayName": yc}}, "frame": {"title": title, "showTitle": True}}},
            "position": {"x": x, "y": y, "width": w, "height": h}}

PAL = {"published": "#2DD4BF", "quarantined": "#F43F5E", "replayed": "#A78BFA"}

def stacked(name, dataset, title, x, y, w, h):
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {"datasetName": dataset, "fields": [
              {"name": "batch_feed", "expression": "`batch_feed`"}, {"name": "kind", "expression": "`kind`"}, {"name": "sum(row_count)", "expression": "SUM(`row_count`)"}],
              "disaggregated": False}}],
            "spec": {"version": 3, "widgetType": "bar", "encodings": {
              "x": {"fieldName": "batch_feed", "scale": {"type": "categorical"}, "displayName": "batch / feed"},
              "y": {"fieldName": "sum(row_count)", "scale": {"type": "quantitative"}, "displayName": "rows"},
              "color": {"fieldName": "kind", "scale": {"type": "categorical", "mappings": [{"value": k, "color": v} for k, v in PAL.items()]}, "displayName": "fate"}},
              "frame": {"title": title, "showTitle": True}}},
            "position": {"x": x, "y": y, "width": w, "height": h}}

def banner(name, lines, y=0, h=3):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": [l + "\n" for l in lines]}}, "position": {"x": 0, "y": y, "width": 6, "height": h}}

pages = [
 {"name": "health", "displayName": "1 Pipeline & DQ health", "pageType": "PAGE_TYPE_CANVAS", "layout": [
   counter("k1", "kpi", "source_rows", "Source rows (bronze)", 0, 0), counter("k2", "kpi", "published_rows", "Published (silver)", 2, 0),
   counter("k3", "kpi", "open_quarantine", "Open quarantine", 4, 0), counter("k4", "kpi", "resolved_quarantine", "Resolved (replayed)", 0, 3),
   counter("k5", "kpi", "unbalanced_batches", "Batches not balanced", 2, 3), counter("k6", "kpi", "pending_approvals", "Pending approvals", 4, 3),
   table("t_recon", "recon", ["feed","batch_id","source_rows","published_clean_rows","quarantined_rows","replayed_rows","unaccounted_rows","recon_status","row_band_status","freshness_status"], "Row conservation: source = published + quarantined", 0, 6, 6, 7),
   table("t_runs", "runs", ["started","task","status","failure_class","rows_in","rows_pass","rows_quarantined","duration_s","error"], "Structured run log", 0, 13, 6, 8)]},
 {"name": "affected", "displayName": "2 Affected records & impact", "pageType": "PAGE_TYPE_CANVAS", "layout": [
   bar("b_rules", "viol_rule", "rule_name", "records", "Rejected records by rule", 0, 0, 3, 7),
   bar("b_rev", "revenue", "batch_id", "est_revenue_at_risk_usd", "Revenue at risk, USD (assumed tariff 0.15/kWh)", 3, 0, 3, 7),
   table("t_viol", "viol", ["batch_id","feed","rule_name","field","severity","records"], "Violations (record, file and batch level)", 0, 7, 6, 8),
   table("t_quar", "quar", ["feed","batch_id","source_file_name","violation_reason","status","approval_status","proposed_action"], "Exception queue (approve safely in the Ops app)", 0, 15, 6, 8),
   table("t_imp", "impact", ["ops_date","region","reading_count","received_readings","quarantined_readings","published_kwh","data_quality_status"], "Consumer impact: region-day quality status", 0, 23, 6, 8)]},
 {"name": "ai", "displayName": "3 Anomalies & AI incident", "pageType": "PAGE_TYPE_CANVAS", "layout": [
   table("t_anom", "anom", ["ops_date","region","risk_rank","risk_score","top_feature","model_version"], "Isolation Forest risk ranking", 0, 0, 6, 7),
   table("t_inc", "inc", ["created","source","confidence","incident_summary","root_cause","recommended_next_action"], "Latest AI incident (grounded in platform evidence)", 0, 7, 6, 9)]},
]
HEAD = {
 "health": ["# ⚡ GridGuard · Contract Control Room", "**Pipeline & data-quality health** — every source row has exactly one fate: *published*, *quarantined* or *replayed*. A batch is sealed only if it balances, stays within its volume band and arrives on time."],
 "affected": ["# ⚡ GridGuard · Affected records & business impact", "What the contracts rejected, why, and what it means for consumers. Revenue at risk uses an **assumed** tariff (0.15 USD/kWh) and counts only in-range rejected readings."],
 "ai": ["# ⚡ GridGuard · Anomalies & AI incident", "Isolation Forest risk per region-day (small-sample demonstration) and the AI incident note — grounded in platform evidence, capped model calls (see ai_call_hard_cap)."]}
for pg in pages:
    shift = 7 if pg["name"] == "health" else 0
    for it in pg["layout"]:
        if pg["name"] == "health" and it["position"]["y"] >= 6:
            it["position"]["y"] += shift
        it["position"]["y"] += 3
    pg["layout"].insert(0, banner("hdr_" + pg["name"], HEAD[pg["name"]]))
    if pg["name"] == "health":
        pg["layout"].append(stacked("ledger_chart", "ledger", "Contract ledger: published vs quarantined vs replayed, per batch and feed", 0, 9, 6, 7))
out = {"datasets": ds(), "pages": pages}
path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "de45_ops_dashboard.lvdash.json")
json.dump(out, open(path, "w"), indent=1)
print("wrote", path, len(json.dumps(out)), "bytes")
