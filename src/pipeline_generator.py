"""Generate pipelines/de45_contract_pipeline.sql from config/contracts.yaml.

CONFIG DRIVES CODE: every rule below is emitted from the contract. Per feed the pipeline has

  de45_bronze_<k>     STREAMING TABLE  raw strings, Auto Loader, rescued-data column (schema drift evidence)
  de45_<k>_checked    MATERIALIZED VIEW typed row + array of violations + is_valid   <-- the ONLY place rules live
  de45_silver_<k>     MATERIALIZED VIEW is_valid rows (+ approved replays), EXPECT constraints in ALERT mode
  de45_quarantine     MATERIALIZED VIEW not is_valid rows with reasons (manual quarantine - see README)
  de45_violations     MATERIALIZED VIEW aggregated violations (record, file and batch level)
  de45_gold_daily_ops / de45_gold_recon  MATERIALIZED VIEWS

Because silver and quarantine are two filters over the SAME checked view, every bronze row has
exactly one disposition:  bronze = silver(non-replayed) + quarantine.
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import ROOT, load_contracts  # noqa: E402

SQLT = {"string": "STRING", "double": "DOUBLE", "timestamp": "TIMESTAMP", "bigint": "BIGINT"}


def _lit(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def _struct(rule: str, field: str, value_expr: str, sev: str = "ERROR") -> str:
    return f"named_struct('rule', {_lit(rule)}, 'field', {_lit(field)}, 'severity', {_lit(sev)}, 'value', CAST({value_expr} AS STRING))"


def bronze_sql(feed: str, cfg: dict) -> str:
    k, cols = cfg["key"], list(cfg["schema"])
    is_json = cfg["format"] == "json"
    schema = ", ".join(f"{c} STRING" for c in cols) + (", _corrupt_record STRING" if is_json else "")
    opts = {"csv": "format => 'csv', header => 'true', mode => 'PERMISSIVE'",
            "json": "format => 'json', columnNameOfCorruptRecord => '_corrupt_record'"}[cfg["format"]]
    corrupt_sel = "_corrupt_record" if is_json else "CAST(NULL AS STRING) AS _corrupt_record"
    allnull = " AND ".join(f"{c} IS NULL" for c in cols)
    return f"""
-- ============================ {feed}: {cfg['name']} ({cfg['format'].upper()}) ============================
CREATE OR REFRESH STREAMING TABLE de45_bronze_{k} (
  -- FAIL policy: a record with NO recognisable contract column (and not a flagged corrupt record) means the producer
  -- sent a different feed/schema entirely. That must STOP the pipeline loudly instead of polluting the lakehouse.
  CONSTRAINT bronze_feed_recognised EXPECT (NOT (({allnull}) AND _corrupt_record IS NULL AND coalesce(_rescued_data, '') NOT LIKE '%_corrupt_record%')) ON VIOLATION FAIL UPDATE,
  -- ALERT policy: additive drift (unknown columns) is kept as evidence in _rescued_data and counted in the event log.
  CONSTRAINT bronze_no_schema_drift EXPECT (_rescued_data IS NULL)
)
COMMENT 'RAW EVIDENCE for {feed}: values exactly as received (strings). Files are consumed once (Auto Loader checkpoint).'
AS SELECT
  {", ".join(cols)},
  _rescued_data,
  {corrupt_sel},
  _metadata.file_path AS source_file,
  _metadata.file_name AS source_file_name,
  _metadata.file_size AS source_file_size,
  _metadata.file_modification_time AS source_file_mtime,
  regexp_extract(_metadata.file_path, 'batch_id=([^/]+)', 1) AS batch_id,
  current_timestamp() AS _ingested_at,
  {_lit(feed)} AS _feed
FROM STREAM read_files('{ROOT}/{cfg['landing_dir']}/', {opts},
  schema => {_lit(schema)}, rescuedDataColumn => '_rescued_data', pathGlobFilter => {_lit(cfg['file_glob'])});
"""


def manifest_sql() -> str:
    return f"""
-- ============================ producer manifests (declared row counts + landing time) ============================
CREATE OR REFRESH STREAMING TABLE de45_batch_manifest
COMMENT 'What the producer declared per file: rows, landing time, sha256. Drives freshness and control-total rules.'
AS SELECT batch_id, to_date(business_date) AS business_date, file_name, CAST(declared_rows AS BIGINT) AS declared_rows,
  to_timestamp(landed_at) AS landed_at, sha256,
  regexp_extract(_metadata.file_path, 'manifests/([^/]+)/', 1) AS feed_dir,
  _metadata.file_path AS manifest_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('{ROOT}/manifests/', format => 'json',
  schema => 'batch_id STRING, business_date STRING, file_name STRING, declared_rows STRING, landed_at STRING, sha256 STRING',
  pathGlobFilter => 'manifest_*.json');
"""


def checked_sql(feed: str, cfg: dict, policy: dict) -> str:
    k, cols, sch = cfg["key"], list(cfg["schema"]), cfg["schema"]
    cl = ", ".join(cols)
    keys, bk = cfg["unique_key"], cfg["business_key"]
    ts = cfg["timestamp_field"]
    rcols = ",\n    ".join(f"nullif(trim({c}), '') AS r_{c}" for c in cols)

    def texpr(c):
        t = sch[c]
        if t == "string":
            return f"nullif(trim({c}), '')"
        if t == "timestamp":
            return f"try_to_timestamp(trim({c}), {_lit(cfg['ts_format'])})"
        return f"try_cast(trim({c}) AS {SQLT[t]})"

    tcols = ",\n    ".join(f"{texpr(c)} AS t_{c}" for c in cols)
    nn = ",\n    ".join(f"count({c}) OVER (PARTITION BY source_file) AS nn_{c}" for c in cols)
    cases = []
    for c in cols:   # schema: column absent / entirely empty in a file
        cases.append(f"CASE WHEN file_rows > 0 AND nn_{c} = 0 THEN {_struct('schema_missing_column', c, _lit('column absent or entirely empty in file'))} END")
    for c in cfg["not_null"]:
        cases.append(f"CASE WHEN r_{c} IS NULL AND NOT (file_rows > 0 AND nn_{c} = 0) THEN {_struct('not_null', c, _lit('<null>'))} END")
    for c, t in sch.items():
        if t != "string":
            cases.append(f"CASE WHEN r_{c} IS NOT NULL AND t_{c} IS NULL THEN {_struct('type_cast', c, f'r_{c}')} END")
    for c, r in cfg.get("range_rules", {}).items():
        cases.append(f"CASE WHEN t_{c} IS NOT NULL AND (t_{c} < {r['min']} OR t_{c} > {r['max']}) THEN {_struct('range', c, f'r_{c}')} END")
    for c, vals in cfg.get("allowed_values", {}).items():
        lst = ", ".join(_lit(v) for v in vals)
        cases.append(f"CASE WHEN r_{c} IS NOT NULL AND r_{c} NOT IN ({lst}) THEN {_struct('allowed_values', c, f'r_{c}')} END")
    for c, pat in cfg.get("patterns", {}).items():
        cases.append(f"CASE WHEN r_{c} IS NOT NULL AND NOT (r_{c} RLIKE {_lit(pat)}) THEN {_struct('pattern', c, f'r_{c}')} END")
    tol = int(policy["future_tolerance_minutes"])
    cases.append(f"CASE WHEN t_{ts} IS NOT NULL AND t_{ts} > current_timestamp() + INTERVAL {tol} MINUTES THEN {_struct('future_timestamp', ts, f'r_{ts}')} END")
    cases_sql = ",\n        ".join(cases)
    keys_r = ", ".join(f"r_{x}" for x in keys)
    keys_notnull = " AND ".join(f"r_{x} IS NOT NULL" for x in keys)
    keystr = f"concat_ws('|', {keys_r})"
    kfield = ",".join(keys)
    bkfield = ",".join(bk)
    hash_cols = ", ".join(f"CAST(t_{c} AS STRING)" for c in cols)
    maxlag = cfg["freshness_max_lag_hours"]
    return f"""
-- ============ {feed}: THE CONTRACT ENGINE - every rule evaluated once, here ============
CREATE OR REFRESH MATERIALIZED VIEW de45_{k}_checked
COMMENT 'Typed rows + array of contract violations + is_valid for {feed}. Silver and quarantine are filters over this view.'
AS
WITH raw AS (
  SELECT b.*,
    md5(concat(b.source_file, '|', to_json(struct({cl})), '|',
        CAST(row_number() OVER (PARTITION BY b.source_file, to_json(struct({cl})) ORDER BY b._ingested_at) AS STRING))) AS bronze_row_id
  FROM de45_bronze_{k} b
),
typed AS (
  SELECT raw.*,
    {rcols},
    {tcols},
    count(*) OVER (PARTITION BY source_file) AS file_rows,
    {nn},
    (_corrupt_record IS NOT NULL OR coalesce(_rescued_data, '') LIKE '%_corrupt_record%') AS is_malformed,
    (_rescued_data IS NOT NULL AND NOT (_corrupt_record IS NOT NULL OR coalesce(_rescued_data, '') LIKE '%_corrupt_record%')) AS has_extra_cols,
    array_join(array_sort(array_remove(map_keys(from_json(_rescued_data, 'map<string,string>')), '_file_path')), ',') AS extra_cols,
    m.landed_at, m.business_date, m.declared_rows AS manifest_declared_rows, m.sha256 AS manifest_sha256,
    (unix_timestamp(m.landed_at) - unix_timestamp(CAST(date_add(m.business_date, 1) AS TIMESTAMP))) / 3600.0 AS lag_h
  FROM raw
  LEFT JOIN (SELECT batch_id, file_name, max(landed_at) AS landed_at, max(business_date) AS business_date,
                    max(declared_rows) AS declared_rows, max(sha256) AS sha256
             FROM de45_batch_manifest GROUP BY batch_id, file_name) m
    ON m.batch_id = raw.batch_id AND m.file_name = raw.source_file_name
),
base AS (
  SELECT typed.*,
    md5(concat_ws('|', {hash_cols})) AS record_hash,
    CASE WHEN is_malformed THEN array({_struct('malformed_record', '*', 'substr(coalesce(_corrupt_record, _rescued_data), 1, 120)')})
         ELSE filter(array(
        {cases_sql}
         ), x -> x IS NOT NULL) END AS viol_base
  FROM typed
),
ranked AS (
  SELECT base.*,
    row_number() OVER w AS rn,
    first_value(batch_id) OVER w AS canon_batch,
    first_value(record_hash) OVER w AS canon_hash
  FROM base
  WINDOW w AS (PARTITION BY {keys_r} ORDER BY (size(viol_base) = 0) DESC, batch_id, source_file, bronze_row_id)
),
fin AS (
  SELECT ranked.*,
    concat(viol_base, filter(array(
      CASE WHEN rn > 1 AND {keys_notnull} AND canon_batch = batch_id THEN {_struct('unique_key', kfield, keystr)} END,
      CASE WHEN rn > 1 AND {keys_notnull} AND canon_batch <> batch_id AND canon_hash = record_hash THEN {_struct('published_duplicate', bkfield, keystr)} END,
      CASE WHEN rn > 1 AND {keys_notnull} AND canon_batch <> batch_id AND canon_hash <> record_hash THEN {_struct('published_conflict', bkfield, keystr)} END
    ), x -> x IS NOT NULL)) AS violations
  FROM ranked
)
SELECT fin.*,
  (size(filter(violations, x -> x.severity = 'ERROR')) = 0) AS is_valid,
  concat_ws('|', {", ".join(f"r_{x}" for x in bk)}) AS business_key,
  CASE WHEN lag_h > {maxlag} THEN 'LATE_ARRIVAL' ELSE 'CLEAN' END AS quality_flag
FROM fin;
"""


def _expect_clauses(cfg: dict) -> str:
    out = []
    for c in cfg["not_null"]:
        out.append(f"  CONSTRAINT expect_not_null_{c} EXPECT ({c} IS NOT NULL)")
    for c, r in cfg.get("range_rules", {}).items():
        out.append(f"  CONSTRAINT expect_{c}_valid EXPECT ({c} BETWEEN {r['min']} AND {r['max']})")
    for c, vals in cfg.get("allowed_values", {}).items():
        out.append(f"  CONSTRAINT expect_{c}_allowed EXPECT ({c} IN ({', '.join(_lit(v) for v in vals)}))")
    for c, pat in cfg.get("patterns", {}).items():
        out.append(f"  CONSTRAINT expect_{c}_format EXPECT ({c} RLIKE {_lit(pat)})")
    return ",\n".join(out)


def silver_sql(feed: str, cfg: dict) -> str:
    k, cols = cfg["key"], list(cfg["schema"])
    sel = ",\n  ".join(f"t_{c} AS {c}" for c in cols)
    tail = "bronze_row_id, batch_id, source_file, source_file_name, record_hash, quality_flag, _ingested_at AS bronze_ingested_at"
    base = f"SELECT\n  {sel},\n  {tail}\nFROM de45_{k}_checked WHERE is_valid"
    replay = ""
    for f in cfg.get("replayable_fields", []):
        allowed = ", ".join(_lit(v) for v in cfg["allowed_values"][f])
        sel_r = ",\n  ".join(("get_json_object(a.proposed_fix, '$.new_value') AS " + c) if c == f else f"c.t_{c} AS {c}" for c in cols)
        join_keys = " AND ".join(f"v.t_{x} = c.t_{x}" for x in cfg["business_key"])
        replay += f"""
UNION ALL
-- APPROVED replay of a quarantined record: ONLY if the sole violation was not_null:{f}, the reviewer's fix passes the
-- allowed-values rule, and no valid record with the same key already exists. (SDP views cannot be MERGE targets.)
SELECT
  {sel_r},
  c.bronze_row_id, c.batch_id, c.source_file, c.source_file_name, c.record_hash, 'REPLAYED' AS quality_flag, c._ingested_at AS bronze_ingested_at
FROM de45_{k}_checked c
JOIN de45_quarantine_approvals a ON a.bronze_row_id = c.bronze_row_id
LEFT ANTI JOIN (SELECT {", ".join("t_" + x for x in cfg["business_key"])} FROM de45_{k}_checked WHERE is_valid) v ON {join_keys}
WHERE a.status = 'APPROVED' AND NOT c.is_valid AND size(c.violations) = 1
  AND c.violations[0].rule = 'not_null' AND c.violations[0].field = {_lit(f)}
  AND get_json_object(a.proposed_fix, '$.field') = {_lit(f)}
  AND get_json_object(a.proposed_fix, '$.new_value') IN ({allowed})"""
    return f"""
CREATE OR REFRESH MATERIALIZED VIEW de45_silver_{k} (
{_expect_clauses(cfg)}
)
COMMENT 'SILVER {feed}: contract-valid, typed, de-duplicated records. EXPECT constraints run in ALERT mode (metrics in the event log; must stay 100%).'
AS {base}{replay};
"""


def quarantine_sql(contracts: dict) -> str:
    parts = []
    for feed, cfg in contracts["feeds"].items():
        k, cols = cfg["key"], list(cfg["schema"])
        parts.append(f"""SELECT {_lit(feed)} AS feed, c.batch_id, c.bronze_row_id, c.source_file, c.source_file_name, c.business_key,
  to_json(struct({", ".join("c." + x for x in cols)}, c._rescued_data)) AS payload,
  array_join(transform(filter(c.violations, x -> x.severity = 'ERROR'), x -> concat(x.rule, ':', x.field, '=', coalesce(x.value, 'NULL'))), '; ') AS violation_reason,
  array_distinct(transform(filter(c.violations, x -> x.severity = 'ERROR'), x -> concat(x.rule, ':', x.field))) AS rules,
  'ERROR' AS severity, c._ingested_at AS quarantined_at,
  CASE WHEN s.bronze_row_id IS NOT NULL THEN 'RESOLVED' ELSE 'OPEN' END AS status,
  CASE WHEN s.bronze_row_id IS NOT NULL THEN 'REPLAYED_TO_SILVER' END AS resolution,
  CASE WHEN s.bronze_row_id IS NOT NULL THEN a.approved_by END AS resolved_by,
  CASE WHEN s.bronze_row_id IS NOT NULL THEN a.approved_at END AS resolved_at
FROM de45_{k}_checked c
LEFT JOIN de45_quarantine_approvals a ON a.bronze_row_id = c.bronze_row_id AND a.status = 'APPROVED'
LEFT JOIN (SELECT bronze_row_id FROM de45_silver_{k} WHERE quality_flag = 'REPLAYED') s ON s.bronze_row_id = c.bronze_row_id
WHERE NOT c.is_valid""")
    head = """
-- ============ MANUAL QUARANTINE (native quarantine is not GA in SDP; explicit by design - see README) ============
-- One row per rejected record (never one per rule) so that  bronze = silver + quarantine  holds exactly.
CREATE OR REFRESH MATERIALIZED VIEW de45_quarantine
COMMENT 'Every record that failed the contract, with ALL its reasons. Nothing is dropped; Bronze keeps the raw evidence.'
AS
"""
    return head + "\nUNION ALL\n".join(parts) + ";\n"


def violations_sql(contracts: dict) -> str:
    rec, files = [], []
    for feed, cfg in contracts["feeds"].items():
        k = cfg["key"]
        rec.append(f"""SELECT {_lit(feed)} AS feed, batch_id, source_file_name AS source_file, v.rule AS rule_name, v.field AS field,
    v.severity AS severity, v.value AS value, _ingested_at
  FROM de45_{k}_checked LATERAL VIEW explode(violations) t AS v""")
        files.append(f"""SELECT {_lit(feed)} AS feed, batch_id, source_file_name AS source_file, count(*) AS n, max(lag_h) AS lag_h,
    max(manifest_declared_rows) AS declared, sum(CASE WHEN has_extra_cols THEN 1 ELSE 0 END) AS extra_rows,
    max(extra_cols) AS extra_cols, min(_ingested_at) AS first_seen,
    {cfg['freshness_max_lag_hours']} AS max_lag, {cfg['min_rows_per_batch']} AS min_rows, {cfg['max_rows_per_batch']} AS max_rows
  FROM de45_{k}_checked GROUP BY batch_id, source_file_name""")
    REC = "\n  UNION ALL\n  ".join(rec)
    FILES = "\n  UNION ALL\n  ".join(files)
    return f"""
-- ============ VIOLATIONS: record-level (aggregated) + file-level + batch-level ============
CREATE OR REFRESH MATERIALIZED VIEW de45_violations
COMMENT 'Contract violations per batch/rule/field. Record-level rules aggregate the checked views; file/batch rules come from manifests.'
AS
WITH rec AS (
  {REC}
),
f AS (
  {FILES}
),
rec_agg AS (
  SELECT batch_id, feed, rule_name, field, severity,
    array_join(slice(array_sort(collect_set(value)), 1, 3), ' | ') AS offending_value,
    count(*) AS record_count, min(_ingested_at) AS first_seen_ts, 'RECORD' AS scope, source_file
  FROM rec GROUP BY batch_id, feed, rule_name, field, severity, source_file
),
file_v AS (
  SELECT batch_id, feed, 'freshness_lag' AS rule_name, '*' AS field, 'WARN' AS severity,
    concat('lag=', round(lag_h, 1), 'h > max ', max_lag, 'h') AS offending_value, n AS record_count, first_seen AS first_seen_ts, 'FILE' AS scope, source_file
  FROM f WHERE lag_h > max_lag
  UNION ALL
  SELECT batch_id, feed, 'control_total_mismatch', '*', 'WARN', concat('declared=', declared, ' actual=', n), abs(declared - n), first_seen, 'FILE', source_file
  FROM f WHERE declared IS NOT NULL AND declared <> n
  UNION ALL
  SELECT batch_id, feed, 'schema_extra_column', '*', 'WARN', extra_cols, extra_rows, first_seen, 'FILE', source_file
  FROM f WHERE extra_rows > 0
  UNION ALL
  SELECT batch_id, feed, 'row_band', '*', 'WARN', concat('rows=', sum(n), ' expected=[', max(min_rows), ',', max(max_rows), ']'),
    sum(n), min(first_seen), 'BATCH', '(batch)'
  FROM f GROUP BY batch_id, feed HAVING sum(n) < max(min_rows) OR sum(n) > max(max_rows)
)
SELECT batch_id, feed, rule_name, field, severity, offending_value, record_count, first_seen_ts, scope, source_file FROM rec_agg
UNION ALL
SELECT batch_id, feed, rule_name, field, severity, offending_value, record_count, first_seen_ts, scope, source_file FROM file_v;
"""


def gold_sql(contracts: dict) -> str:
    a, b = contracts["feeds"]["FEED-A"], contracts["feeds"]["FEED-B"]
    regions = ", ".join(_lit(r) for r in a["allowed_values"]["region"])
    recon_parts = []
    for feed, cfg in contracts["feeds"].items():
        k = cfg["key"]
        recon_parts.append(f"""SELECT {_lit(feed)} AS feed, bz.batch_id, bz.n AS source_rows, coalesce(s.n, 0) AS published_clean_rows,
    coalesce(q.n, 0) AS quarantined_rows, coalesce(q.r, 0) AS replayed_rows
  FROM (SELECT batch_id, count(*) AS n FROM de45_bronze_{k} GROUP BY batch_id) bz
  LEFT JOIN (SELECT batch_id, count(*) AS n FROM de45_silver_{k} WHERE quality_flag <> 'REPLAYED' GROUP BY batch_id) s USING (batch_id)
  LEFT JOIN (SELECT batch_id, count(*) AS n, sum(CASE WHEN status = 'RESOLVED' THEN 1 ELSE 0 END) AS r
             FROM de45_quarantine WHERE feed = {_lit(feed)} GROUP BY batch_id) q USING (batch_id)""")
    RECON = "\n  UNION ALL\n  ".join(recon_parts)
    return f"""
-- ============================ GOLD ============================
CREATE OR REFRESH MATERIALIZED VIEW de45_gold_daily_ops
COMMENT 'Region-day operations facts for consumers. Built only from contract-valid Silver; quality status explains any caveat.'
AS
WITH regions AS (SELECT explode(array({regions})) AS region),
dates AS (SELECT DISTINCT to_date(reading_ts) AS d FROM de45_silver_meter UNION SELECT DISTINCT to_date(start_ts) FROM de45_silver_outage),
m AS (SELECT region, to_date(reading_ts) AS d, count(*) AS c, sum(kwh) AS k, avg(voltage) AS v,
        max(quality_flag = 'LATE_ARRIVAL') AS late FROM de45_silver_meter GROUP BY region, to_date(reading_ts)),
o AS (SELECT region, to_date(start_ts) AS d, count(*) AS oc, sum(duration_min) AS om,
        max(quality_flag = 'LATE_ARRIVAL') AS late FROM de45_silver_outage GROUP BY region, to_date(start_ts)),
q AS (SELECT c.r_region AS region, to_date(c.t_reading_ts) AS d, count(*) AS qn
      FROM de45_meter_checked c
      LEFT ANTI JOIN (SELECT bronze_row_id FROM de45_silver_meter WHERE quality_flag = 'REPLAYED') s ON s.bronze_row_id = c.bronze_row_id
      WHERE NOT c.is_valid AND c.t_reading_ts IS NOT NULL AND c.r_region IN ({regions}) GROUP BY c.r_region, to_date(c.t_reading_ts)),
inc AS (SELECT DISTINCT mf.business_date AS d FROM de45_violations v JOIN de45_batch_manifest mf ON mf.batch_id = v.batch_id
        WHERE v.rule_name = 'row_band')
SELECT regions.region, dates.d AS ops_date,
  coalesce(m.c, 0) AS reading_count, round(coalesce(m.k, 0), 2) AS total_kwh, round(m.k / nullif(m.c, 0), 3) AS avg_kwh,
  round(m.v, 2) AS avg_voltage, coalesce(o.oc, 0) AS outage_count, coalesce(o.om, 0) AS outage_minutes,
  coalesce(q.qn, 0) AS quarantined_readings,
  coalesce(m.c, 0) + coalesce(q.qn, 0) AS received_readings,
  CASE WHEN inc.d IS NOT NULL THEN 'INCOMPLETE_SOURCE'
       WHEN coalesce(m.late, false) OR coalesce(o.late, false) THEN 'LATE_DATA'
       WHEN coalesce(q.qn, 0) > 0 THEN 'PARTIAL_QUARANTINED' ELSE 'CLEAN' END AS data_quality_status
FROM dates CROSS JOIN regions
LEFT JOIN m ON m.region = regions.region AND m.d = dates.d
LEFT JOIN o ON o.region = regions.region AND o.d = dates.d
LEFT JOIN q ON q.region = regions.region AND q.d = dates.d
LEFT JOIN inc ON inc.d = dates.d;

CREATE OR REFRESH MATERIALIZED VIEW de45_gold_recon
COMMENT 'Row conservation per feed/batch: source (bronze) = published clean + quarantined. Replays are shown separately.'
AS
WITH r AS (
  {RECON}
)
SELECT r.feed, r.batch_id, r.source_rows, r.published_clean_rows, r.quarantined_rows, r.replayed_rows,
  r.source_rows - r.published_clean_rows - r.quarantined_rows AS unaccounted_rows,
  CASE WHEN r.source_rows - r.published_clean_rows - r.quarantined_rows = 0 THEN 'BALANCED' ELSE 'MISMATCH' END AS recon_status,
  CASE WHEN bd.batch_id IS NOT NULL THEN 'OUT_OF_BAND' ELSE 'IN_BAND' END AS row_band_status,
  CASE WHEN fr.batch_id IS NOT NULL THEN 'STALE' ELSE 'FRESH' END AS freshness_status
FROM r
LEFT JOIN (SELECT DISTINCT feed, batch_id FROM de45_violations WHERE rule_name = 'row_band') bd ON bd.feed = r.feed AND bd.batch_id = r.batch_id
LEFT JOIN (SELECT DISTINCT feed, batch_id FROM de45_violations WHERE rule_name = 'freshness_lag') fr ON fr.feed = r.feed AND fr.batch_id = r.batch_id;
"""


def generate(contracts: dict | None = None) -> str:
    c = contracts or load_contracts()
    out = [f"-- GENERATED by src/pipeline_generator.py from config/contracts.yaml (contract version {c['version']}).",
           "-- DO NOT EDIT BY HAND: change the contract and regenerate.", manifest_sql()]
    for feed, cfg in c["feeds"].items():
        out.append(bronze_sql(feed, cfg))
    for feed, cfg in c["feeds"].items():
        out.append(checked_sql(feed, cfg, c["policy"]))
    for feed, cfg in c["feeds"].items():
        out.append(silver_sql(feed, cfg))
    out += [quarantine_sql(c), violations_sql(c), gold_sql(c)]
    return "\n".join(out)


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "pipelines", "de45_contract_pipeline.sql")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    sql = generate()
    with open(path, "w", newline="\n") as f:
        f.write(sql)
    print("wrote", os.path.normpath(path), len(sql.splitlines()), "lines")
