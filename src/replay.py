"""Approval-gated quarantine replay (SAFE by construction).

* propose():  writes PENDING proposals to de45_quarantine_approvals. Changes nothing else.
* approve():  the human/reviewer step (PENDING -> APPROVED / REJECTED) with actor + time.
* The REPLAY itself is applied declaratively by the next SDP pipeline update: the Silver view
  includes a record only if (a) its approval is APPROVED, (b) its ONLY violation was the repaired
  field, (c) the repaired value passes the contract, (d) no valid record with the same key exists.
* Nothing is hard-deleted: the quarantine row stays (status RESOLVED, actor, time) and Bronze keeps the raw evidence.
"""
from __future__ import annotations

import json
import uuid

from common import fq, sql_str

DEMO_ACTOR = "reviewer.demo (safe-test)"


def meter_master(spark) -> dict:
    rows = spark.sql(f"""SELECT meter_id, first(region) AS region FROM {fq('de45_silver_meter')}
                         WHERE quality_flag <> 'REPLAYED' GROUP BY meter_id HAVING count(DISTINCT region) = 1""").collect()
    return {r.meter_id: r.region for r in rows}


def propose(spark) -> int:
    master = meter_master(spark)
    known = {r.bronze_row_id for r in spark.table(fq("de45_quarantine_approvals")).select("bronze_row_id").collect()}
    out = []
    for q in spark.table(fq("de45_quarantine")).filter("status = 'OPEN'").collect():
        if q.bronze_row_id in known:
            continue
        rules = list(q.rules or [])
        payload = json.loads(q.payload) if q.payload else {}
        fix, replayable = {"action": "SOURCE_CORRECTION_REQUIRED", "basis": "value cannot be repaired from trusted data"}, False
        if rules and all(r.startswith("published_duplicate") for r in rules):
            fix = {"action": "CLOSE_AS_DUPLICATE", "basis": "identical record already published (no data change needed)"}
        elif any(r.startswith("published_conflict") for r in rules):
            fix = {"action": "MANUAL_REVIEW_CONFLICT", "basis": "same key, different values than the published record"}
        elif q.feed == "FEED-A" and rules == ["not_null:region"] and master.get(payload.get("meter_id")):
            fix = {"action": "SET_FIELD", "field": "region", "new_value": master[payload["meter_id"]],
                   "basis": "region from trusted meter master (single region in Silver history)"}
            replayable = True
        out.append((uuid.uuid4().hex[:12], q.bronze_row_id, q.feed, q.batch_id, q.violation_reason, json.dumps(fix), replayable))
    if out:
        spark.createDataFrame(out, "approval_id string, bronze_row_id string, feed string, batch_id string, violation string, "
                                   "proposed_fix string, replayable boolean").createOrReplaceTempView("_stg_prop")
        spark.sql(f"""INSERT INTO {fq('de45_quarantine_approvals')} SELECT approval_id, bronze_row_id, feed, batch_id, violation,
            proposed_fix, replayable, 'PENDING', current_timestamp(), CAST(NULL AS STRING), CAST(NULL AS TIMESTAMP),
            CAST(NULL AS TIMESTAMP), false, CAST(NULL AS STRING) FROM _stg_prop""")
    return len(out)


def approve(spark, bronze_row_ids: list[str], actor: str, decision: str = "APPROVED", safe_test: bool = False) -> int:
    assert decision in ("APPROVED", "REJECTED") and actor.strip(), "decision + actor are mandatory (audit trail)"
    ids = ",".join(sql_str(i) for i in bronze_row_ids)
    spark.sql(f"""UPDATE {fq('de45_quarantine_approvals')} SET status = {sql_str(decision)}, approved_by = {sql_str(actor)},
        approved_at = current_timestamp(), safe_test_mode = {str(safe_test).lower()}
        WHERE status = 'PENDING' AND bronze_row_id IN ({ids})""")
    return spark.sql(f"SELECT count(*) n FROM {fq('de45_quarantine_approvals')} WHERE bronze_row_id IN ({ids}) AND status = {sql_str(decision)}").collect()[0].n


def preseed_demo_approvals(spark, n: int = 3) -> list[str]:
    ids = [r.bronze_row_id for r in spark.sql(f"""SELECT bronze_row_id FROM {fq('de45_quarantine_approvals')}
                 WHERE status = 'PENDING' AND replayable ORDER BY batch_id, bronze_row_id LIMIT {n}""").collect()]
    if ids:
        approve(spark, ids, DEMO_ACTOR, "APPROVED", safe_test=True)
    return ids
