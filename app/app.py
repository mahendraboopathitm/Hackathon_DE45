"""GridGuard - DE-045 Contract Control Room (Databricks App, Streamlit).

Inspect a quarantined record, follow its evidence trail, and approve/reject a SAFE action.
* Reads de45_quarantine / _approvals / _gold_recon / _pipeline_runs / _incidents.
* Writes ONLY to de45_quarantine_approvals (PENDING -> APPROVED/REJECTED, with actor + time from the signed-in identity).
* An approval never edits Silver directly: the next pipeline update replays the record, and only if it re-passes the contract.
* Only proposals flagged replayable can be approved; everything else can only be rejected/acknowledged (needs a source correction).
"""
import json
import os

import pandas as pd
import streamlit as st
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem

import theme
from theme import chip, esc, kpi, section

WH = os.environ["DE45_WAREHOUSE_ID"]
S = f"{os.environ.get('DE45_CATALOG', 'mahendra_m')}.{os.environ.get('DE45_SCHEMA', 'utilities_data_contracts')}"
PIPELINE_ID = os.environ.get("DE45_PIPELINE_ID", "")

st.set_page_config(page_title="GridGuard | Contract Control Room", page_icon="⚡", layout="wide")
st.markdown(theme.CSS, unsafe_allow_html=True)
w = WorkspaceClient()
actor = st.context.headers.get("x-forwarded-email") or st.context.headers.get("x-forwarded-preferred-username") or "local-preview"


def run(sql: str, params: dict | None = None) -> pd.DataFrame:
    plist = [StatementParameterListItem(name=k, value=str(v)) for k, v in (params or {}).items()]
    r = w.statement_execution.execute_statement(statement=sql, warehouse_id=WH, parameters=plist or None, wait_timeout="30s")
    if r.status.state.value != "SUCCEEDED":
        raise RuntimeError(r.status.error.message if r.status.error else str(r.status.state))
    cols = [c.name for c in r.manifest.schema.columns] if r.manifest and r.manifest.schema.columns else []
    return pd.DataFrame(r.result.data_array or [], columns=cols) if r.result else pd.DataFrame(columns=cols)


@st.cache_data(ttl=20, show_spinner=False)
def q(sql: str) -> pd.DataFrame:
    return run(sql)


def n(x) -> int:
    try:
        return int(float(x))
    except Exception:  # noqa: BLE001
        return 0


# ------------------------------------------------------------------ header
st.markdown(f"""<div class="gg-top"><div class="gg-brand">{theme.MARK}<div>
<div class="gg-title">Grid<span>Guard</span></div><div class="gg-sub">Contract Control Room &middot; DE-045 Utilities</div></div></div>
<div class="gg-meta"><span class="pill live"><b>live</b> &middot; {esc(S)}</span><span class="pill">operator <b>{esc(actor)}</b></span></div></div>""",
            unsafe_allow_html=True)

k = q(f"""SELECT (SELECT count(*) FROM {S}.de45_silver_meter) + (SELECT count(*) FROM {S}.de45_silver_outage) published,
 (SELECT count(*) FROM {S}.de45_quarantine WHERE status='OPEN') open_q, (SELECT count(*) FROM {S}.de45_quarantine WHERE status='RESOLVED') resolved_q,
 (SELECT count(*) FROM {S}.de45_quarantine_approvals WHERE status='PENDING' AND replayable) pend_replay,
 (SELECT count(*) FROM {S}.de45_gold_recon WHERE recon_status <> 'BALANCED') unbalanced,
 (SELECT count(*) FROM {S}.de45_gold_recon) batches""").iloc[0]
st.markdown('<div class="kpis">' + "".join([
    kpi("Sealed rows", f"{n(k.published):,}", "published to Silver", "var(--teal)"),
    kpi("In quarantine", n(k.open_q), "open exceptions", "var(--rose)"),
    kpi("Replayed", n(k.resolved_q), "approved → Silver", "var(--violet)"),
    kpi("Awaiting review", n(k.pend_replay), "replayable, pending", "var(--amber)"),
    kpi("Unbalanced batches", n(k.unbalanced), "source ≠ published + quarantined", "var(--teal)" if n(k.unbalanced) == 0 else "var(--rose)"),
    kpi("Batches tracked", n(k.batches), "feed × batch", "var(--sky)")]) + "</div>", unsafe_allow_html=True)

tab_l, tab_q, tab_h = st.tabs(["CONTRACT LEDGER", "EXCEPTION QUEUE", "RUNS & INCIDENT"])

# ------------------------------------------------------------------ ledger
with tab_l:
    st.markdown(section("Contract ledger", "every source row has exactly one fate: published, quarantined or replayed"), unsafe_allow_html=True)
    rc = q(f"SELECT feed, batch_id, source_rows, published_clean_rows, quarantined_rows, replayed_rows, unaccounted_rows, recon_status, row_band_status, freshness_status FROM {S}.de45_gold_recon ORDER BY batch_id DESC, feed")
    rows = []
    for r in rc.itertuples():
        src, pub, qua, rep = n(r.source_rows), n(r.published_clean_rows), n(r.quarantined_rows), n(r.replayed_rows)
        base = max(src, 1)
        wp, wq = pub / base * 100, (qua - rep) / base * 100
        wr = rep / base * 100
        sealed = r.recon_status == "BALANCED" and r.row_band_status == "IN_BAND" and r.freshness_status == "FRESH"
        flags = "".join([chip("BALANCED", "ok") if r.recon_status == "BALANCED" else chip("MISMATCH", "err"),
                         chip("OUT OF BAND", "warn") if r.row_band_status != "IN_BAND" else "",
                         chip("STALE", "warn") if r.freshness_status != "FRESH" else ""])
        rows.append(f"""<div class="lrow"><div class="lname">{esc(r.batch_id)}<small>{esc(r.feed)}</small></div>
<div><div class="bar"><i class="p" style="width:{wp:.2f}%"></i><i class="q" style="width:{wq:.2f}%"></i><i class="r" style="width:{wr:.2f}%"></i></div>
<div class="bn"><b>{src:,}</b> source &nbsp;=&nbsp; <b>{pub:,}</b> published &nbsp;+&nbsp; <b>{qua:,}</b> quarantined
{f' (<b>{rep}</b> replayed back)' if rep else ''} &nbsp;&middot;&nbsp; unaccounted <b>{n(r.unaccounted_rows)}</b></div></div>
<div>{'<span class="seal ok">&#10003; Sealed</span>' if sealed else '<span class="seal bad">&#9888; Breached</span>'}<div style="margin-top:6px">{flags}</div></div></div>""")
    st.markdown('<div class="ledger">' + "".join(rows) + "</div>", unsafe_allow_html=True)
    st.markdown('<div class="bn" style="margin-top:8px">'
                '<span class="chip ok">published</span><span class="chip err">quarantined</span><span class="chip" style="color:var(--violet)">replayed</span>'
                ' &nbsp;A batch is <b>Sealed</b> only if it balances, is within its volume band and arrived on time.</div>', unsafe_allow_html=True)

    st.markdown(section("Consumer impact", "region-days Gold marks as incomplete instead of presenting a silently low number"), unsafe_allow_html=True)
    imp = q(f"SELECT ops_date, region, reading_count, received_readings, quarantined_readings, data_quality_status FROM {S}.de45_gold_daily_ops WHERE data_quality_status <> 'CLEAN' ORDER BY ops_date DESC, region")
    st.dataframe(imp, use_container_width=True, hide_index=True)

# ------------------------------------------------------------------ exceptions
with tab_q:
    st.markdown(section("AI triage", "advisory only: groups open exceptions and suggests the follow-up. A human still approves every replay"), unsafe_allow_html=True)
    tri = q(f"""SELECT feed, rule_name, fields, open_records, replayable_proposals, action_class, suggestion, rationale, source
                FROM {S}.de45_ai_fix_suggestions WHERE run_id = (SELECT run_id FROM {S}.de45_ai_fix_suggestions ORDER BY created_at DESC LIMIT 1)
                ORDER BY cast(open_records AS int) DESC, feed, rule_name""")
    if len(tri):
        kind = {"REQUEST_CORRECTION_FROM_PRODUCER": "warn", "REVIEW_REPLAY_PROPOSAL": "ok", "CLOSE_AS_DUPLICATE": "", "INVESTIGATE_CONFLICT": "err"}
        n_ai = int((tri.source == "AI_GROUNDED").sum())
        rows = "".join(
            f"""<div class="lrow"><div class="lname">{esc(r.rule_name)}<small>{esc(r.feed)} &middot; {esc(r.fields)}</small></div>
<div><div style="font-size:13px;font-weight:600">{esc(r.suggestion)}</div><div class="bn">{esc(r.rationale)}</div></div>
<div><b>{n(r.open_records)}</b> open<div style="margin-top:6px">{chip(r.action_class.replace('_', ' ').lower(), kind.get(r.action_class, ''))}
{chip('AI' if r.source == 'AI_GROUNDED' else 'rule-based', 'ok' if r.source == 'AI_GROUNDED' else 'warn')}</div></div></div>"""
            for r in tri.head(6).itertuples())
        st.markdown(f'<div class="ledger">{rows}</div><div class="bn" style="margin-top:8px">Showing the 6 largest of <b>{len(tri)}</b> groups &middot; '
                    f'<b>{n_ai}</b> written by the model (numbers checked against the evidence), the rest rule-based.</div>', unsafe_allow_html=True)
        with st.expander(f"All {len(tri)} groups"):
            st.dataframe(tri.drop(columns=["rationale"]), use_container_width=True, hide_index=True)
    else:
        st.info("No AI triage has been generated yet. It runs as the last task of the daily job.")
    c1, c2, c3 = st.columns([1, 1, 1])
    feed = c1.selectbox("Feed", ["All", "FEED-A", "FEED-B"])
    status = c2.selectbox("Quarantine status", ["OPEN", "RESOLVED", "All"])
    only_rep = c3.checkbox("Replayable proposals only")
    where = ["1=1"] + ([f"q.feed = '{feed}'"] if feed != "All" else []) + ([f"q.status = '{status}'"] if status != "All" else []) + (["a.replayable = true"] if only_rep else [])
    df = q(f"""SELECT q.bronze_row_id, q.feed, q.batch_id, q.source_file_name, q.violation_reason, q.status, a.status AS approval, a.replayable,
               get_json_object(a.proposed_fix,'$.action') AS action FROM {S}.de45_quarantine q LEFT JOIN {S}.de45_quarantine_approvals a USING (bronze_row_id)
               WHERE {' AND '.join(where)} ORDER BY (a.replayable = true) DESC, q.batch_id DESC, q.feed LIMIT 300""")
    st.markdown(section("Exception queue", f"{len(df)} record(s)"), unsafe_allow_html=True)
    if len(df):
        labels = {r.bronze_row_id: f"{r.feed} · {r.batch_id} · {r.violation_reason[:70]} · {r.approval}" for r in df.itertuples()}
        pick = st.selectbox("Open an exception", list(labels), format_func=lambda x: labels[x])
        d = run(f"""SELECT q.feed, q.batch_id, q.source_file_name, q.violation_reason, q.payload, q.status, q.resolved_by, q.resolved_at,
                    a.status AS approval, a.replayable, a.proposed_fix, a.approved_by, a.approved_at, m.declared_rows, m.landed_at
                    FROM {S}.de45_quarantine q LEFT JOIN {S}.de45_quarantine_approvals a USING (bronze_row_id)
                    LEFT JOIN {S}.de45_batch_manifest m ON m.batch_id = q.batch_id AND m.file_name = q.source_file_name
                    WHERE q.bronze_row_id = :id""", {"id": pick}).iloc[0]
        replayable = str(d.replayable).lower() == "true"
        resolved = d.status == "RESOLVED"
        fix = {}
        try:
            fix = json.loads(d.proposed_fix) if d.proposed_fix else {}
        except Exception:  # noqa: BLE001
            pass
        reasons = "".join(chip(x.strip().split("=")[0], "err") for x in str(d.violation_reason).split(";") if x.strip())
        steps = [("File", f"{d.source_file_name}<br>declared {esc(d.declared_rows)} rows", "done"),
                 ("Bronze", f"raw row kept<br>id {esc(pick[:10])}…", "done"),
                 ("Violation", reasons or "—", "fail"),
                 ("Quarantine", "RESOLVED" if resolved else "OPEN", "done" if resolved else "fail"),
                 ("Silver", "REPLAYED" if resolved else ("awaiting approval" if replayable else "not eligible"), "done" if resolved else "pend")]
        st.markdown('<div class="card"><h4>Evidence trail</h4><div class="trail">' + "".join(
            f'<div class="step {c}"><div class="dot"></div><div class="t">{esc(t)}</div><div class="d">{dd}</div></div>' for t, dd, c in steps) + "</div></div>", unsafe_allow_html=True)
        L, R = st.columns(2)
        with L:
            try:
                raw = json.dumps(json.loads(d.payload), indent=2)
            except Exception:  # noqa: BLE001
                raw = str(d.payload)
            st.markdown(f'<div class="card"><h4>Record as received</h4><div class="rec">{esc(raw)}</div>'
                        f'<div class="bn" style="margin-top:10px">Why it failed: <b>{esc(d.violation_reason)}</b></div></div>', unsafe_allow_html=True)
        with R:
            st.markdown(f'<div class="card"><h4>Proposed safe action</h4><div class="rec">{esc(json.dumps(fix, indent=2))}</div>'
                        f'<div class="bn" style="margin-top:10px">Approval: <b>{esc(d.approval)}</b>'
                        f'{" by " + esc(d.approved_by) + " at " + esc(d.approved_at) if d.approved_by else ""}</div></div>', unsafe_allow_html=True)
            if resolved:
                st.success(f"Resolved by {d.resolved_by} at {d.resolved_at} - replayed into Silver (Bronze untouched, nothing deleted).")
            elif d.approval == "PENDING":
                st.info("Replayable: applies at the next pipeline update, only if it re-passes the contract." if replayable
                        else "Not replayable - the value cannot be repaired from trusted data. Reject/acknowledge and request a corrected file from the producer.")
                b1, b2 = st.columns(2)
                if b1.button("Approve replay", type="primary", disabled=not replayable, use_container_width=True):
                    run(f"UPDATE {S}.de45_quarantine_approvals SET status='APPROVED', approved_by=:a, approved_at=current_timestamp(), safe_test_mode=false WHERE bronze_row_id=:id AND status='PENDING' AND replayable = true", {"a": actor, "id": pick})
                    st.cache_data.clear(); st.rerun()
                if b2.button("Reject / acknowledge", use_container_width=True):
                    run(f"UPDATE {S}.de45_quarantine_approvals SET status='REJECTED', approved_by=:a, approved_at=current_timestamp() WHERE bronze_row_id=:id AND status='PENDING'", {"a": actor, "id": pick})
                    st.cache_data.clear(); st.rerun()
    st.markdown(section("Apply approvals"), unsafe_allow_html=True)
    if PIPELINE_ID and st.button("Run pipeline update now"):
        try:
            u = w.pipelines.start_update(PIPELINE_ID)
            st.success(f"Pipeline update started: {u.update_id}")
        except Exception as e:  # noqa: BLE001
            st.error(f"Could not start the update from the app ({type(e).__name__}). Trigger job `de45_daily_job` instead.")

# ------------------------------------------------------------------ runs & incident
with tab_h:
    st.markdown(section("AI incident explanation", "grounded in platform evidence; every number must appear in the evidence"), unsafe_allow_html=True)
    inc = q(f"SELECT created_at, source, confidence, incident_summary, root_cause, recommended_next_action FROM {S}.de45_incidents WHERE source='AI_GROUNDED' ORDER BY created_at DESC LIMIT 1")
    if len(inc):
        i = inc.iloc[0]
        st.markdown(f"""<div class="card"><div class="inc"><span class="chip ok">{esc(i.source)}</span><span class="chip">confidence {esc(i.confidence)}</span>
<b>Summary</b>{esc(i.incident_summary)}<b>Likely root cause</b>{esc(i.root_cause)}<b>Recommended action</b>{esc(i.recommended_next_action)}</div></div>""", unsafe_allow_html=True)
    st.markdown(section("Run log", "structured, classified, every task timed"), unsafe_allow_html=True)
    st.dataframe(q(f"SELECT date_format(started_at,'MM-dd HH:mm:ss') started, task, status, failure_class, rows_in, rows_pass, rows_quarantined, round(duration_s,1) duration_s, substr(error_msg,1,140) error FROM {S}.de45_pipeline_runs ORDER BY started_at DESC LIMIT 15"),
                 use_container_width=True, hide_index=True)
