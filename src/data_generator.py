"""DE-045 synthetic data generator (Utilities edition).

Fully reproducible (fixed seed, stdlib only) so it runs identically on a laptop
and in a Databricks notebook. All data is SYNTHETIC.

Feeds
-----
FEED-A  smart-meter readings  -> CSV  : meter_id, reading_ts, kwh, voltage, region
FEED-B  grid outage events    -> JSON : event_id, region, start_ts, duration_min, cause
                                        (newline-delimited, one event per line)

Layout written under ``out_root``::

    <out_root>/feed_a_meter/batch_id=B001/meter_readings_B001.csv
    <out_root>/manifests/feed_a_meter/manifest_B001.json         <- producer control totals (JSON lines)
    <out_root>/feed_b_outage/batch_id=B001/outage_events_B001.json
    <out_root>/_fault_labels/B004.json                           <- evaluation sidecar only

The manifest is what a real producer sends alongside a file: declared row count
and (simulated) landing time. It powers the control-total and freshness checks.
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import random
from datetime import datetime, timedelta

SEED = 45
REGIONS = ["NORTH", "SOUTH", "EAST", "WEST", "CENTRAL"]
CAUSES = ["STORM", "EQUIPMENT_FAILURE", "VEGETATION", "PLANNED_MAINTENANCE", "OVERLOAD"]
METERS_PER_REGION = 120                      # 5 x 120 = 600 readings / day
EVENTS_PER_DAY = 60
BASE_DATE = datetime(2026, 12, 15)           # batch 1 = 2026-12-15, batch 2 = 12-16 ...
NORMAL_LAG_H = 2                             # normal files land 2h after end of business day
FAULT_LATE_LAG_H = 52                        # the late-arriving file lands 52h after

REGION_KWH_MEAN = {"NORTH": 11.0, "SOUTH": 13.0, "EAST": 12.0, "WEST": 12.5, "CENTRAL": 14.0}
REGION_WEIGHT = {r: 1.0 for r in REGIONS}

# The naturally occurring outlier region-day. It is produced by the *generative
# process* (demand surge + voltage sag + comms loss + outage cluster), NOT by a
# label column, so the anomaly model has to find it honestly.
OUTLIER = {"batch_no": 3, "region": "EAST"}

FEED_A_DIR = "feed_a_meter"
FEED_B_DIR = "feed_b_outage"
FAULT_LABEL_DIR = "_fault_labels"
TS_FMT = "%Y-%m-%d %H:%M:%S"


def batch_id(batch_no: int) -> str:
    return f"B{batch_no:03d}"


def batch_date(batch_no: int) -> datetime:
    return BASE_DATE + timedelta(days=batch_no - 1)


def outlier_truth() -> dict:
    return {"region": OUTLIER["region"], "ops_date": batch_date(OUTLIER["batch_no"]).strftime("%Y-%m-%d"),
            "reason": "demand surge + voltage sag + comms loss + outage cluster (generative process)"}


def _rng(batch_no: int, feed: str) -> random.Random:
    return random.Random(f"{SEED}-{feed}-{batch_no}")


def _clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def meter_ids_for(region: str) -> list[str]:
    ridx = REGIONS.index(region)
    start = ridx * METERS_PER_REGION + 1
    return [f"MTR-{n:05d}" for n in range(start, start + METERS_PER_REGION)]


# --------------------------------------------------------------------------- normal data
def generate_meter_rows(batch_no: int) -> list[dict]:
    """~600 rows: one reading per meter for the batch day."""
    rng = _rng(batch_no, "meter")
    day = batch_date(batch_no)
    rows = []
    for region in REGIONS:
        day_factor = rng.gauss(1.0, 0.04)
        mean_kwh = REGION_KWH_MEAN[region] * day_factor
        mean_v, sd_v, sd_k = 232.0, 4.0, 4.0
        meters = meter_ids_for(region)
        if batch_no == OUTLIER["batch_no"] and region == OUTLIER["region"]:
            mean_kwh, sd_k = 30.0, 6.0         # demand surge
            mean_v, sd_v = 225.0, 2.5          # voltage sag
            meters = rng.sample(meters, 105)   # 15 meters silent (comms loss)
        for m in meters:
            ts = day + timedelta(seconds=rng.randint(0, 86399))
            rows.append({
                "meter_id": m,
                "reading_ts": ts.strftime(TS_FMT),
                "kwh": round(_clip(rng.gauss(mean_kwh, sd_k), 0.5, 50.0), 2),
                "voltage": round(_clip(rng.gauss(mean_v, sd_v), 220.0, 245.0), 1),
                "region": region,
            })
    rows.sort(key=lambda r: (r["region"], r["meter_id"]))
    return rows


def generate_outage_rows(batch_no: int) -> list[dict]:
    """60 events per day, 5 causes, duration 5-400 min."""
    rng = _rng(batch_no, "outage")
    day = batch_date(batch_no)
    regions = []
    if batch_no == OUTLIER["batch_no"]:
        regions += [OUTLIER["region"]] * 28    # outage cluster in the outlier region
    others = [r for r in REGIONS if not (batch_no == OUTLIER["batch_no"] and r == OUTLIER["region"])]
    while len(regions) < EVENTS_PER_DAY:
        regions.append(rng.choices(others, weights=[REGION_WEIGHT[r] for r in others])[0])
    rng.shuffle(regions)
    rows = []
    for i, region in enumerate(regions, start=1):
        outlier_evt = batch_no == OUTLIER["batch_no"] and region == OUTLIER["region"]
        dur = rng.randint(120, 400) if outlier_evt else int(_clip(rng.lognormvariate(3.9, 0.7), 5, 400))
        cause = rng.choice(["OVERLOAD", "EQUIPMENT_FAILURE", "STORM"]) if outlier_evt else rng.choice(CAUSES)
        ts = day + timedelta(seconds=rng.randint(0, 86399))
        rows.append({
            "event_id": f"EVT-{day:%Y%m%d}-{i:04d}",
            "region": region,
            "start_ts": ts.strftime(TS_FMT),
            "duration_min": dur,
            "cause": cause,
        })
    return rows


# --------------------------------------------------------------------------- writers
def _landed(batch_no: int, lag_h: float) -> str:
    return (batch_date(batch_no) + timedelta(days=1, hours=lag_h)).strftime(TS_FMT)


def _update_manifest(out_root: str, feed_dir: str, batch_no: int, entry: dict) -> None:
    """Producer manifest = what a real producer sends with a file: declared row count and
    (simulated) landing time. Stored as JSON-lines under <root>/manifests/<feed>/ so the
    pipeline can ingest it like any other feed (it powers the freshness + control-total rules)."""
    d = os.path.join(out_root, "manifests", feed_dir)
    os.makedirs(d, exist_ok=True)
    mp = os.path.join(d, f"manifest_{batch_id(batch_no)}.json")
    rows = []
    if os.path.exists(mp):
        with open(mp) as f:
            rows = [json.loads(x) for x in f if x.strip()]
    rows = [r for r in rows if r["file_name"] != entry["name"]]
    sha = hashlib.sha256(open(os.path.join(out_root, feed_dir, f"batch_id={batch_id(batch_no)}", entry["name"]), "rb").read()).hexdigest()
    rows.append({"batch_id": batch_id(batch_no), "business_date": batch_date(batch_no).strftime("%Y-%m-%d"),
                 "file_name": entry["name"], "declared_rows": entry["declared_rows"], "landed_at": entry["landed_at"],
                 "sha256": sha})
    with open(mp, "w") as f:
        for r in sorted(rows, key=lambda r: r["file_name"]):
            f.write(json.dumps(r) + "\n")


def write_csv(out_root, feed_dir, batch_no, fname, rows, fieldnames, declared_rows=None, lag_h=NORMAL_LAG_H):
    d = os.path.join(out_root, feed_dir, f"batch_id={batch_id(batch_no)}")
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, fname)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, restval="")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if v is None else v) for k, v in r.items()})
    _update_manifest(out_root, feed_dir, batch_no, {"name": fname, "declared_rows": declared_rows if declared_rows is not None else len(rows),
                                   "landed_at": _landed(batch_no, lag_h)})
    return path


def write_jsonl(out_root, feed_dir, batch_no, fname, lines, declared_rows=None, lag_h=NORMAL_LAG_H):
    d = os.path.join(out_root, feed_dir, f"batch_id={batch_id(batch_no)}")
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, fname)
    with open(path, "w") as f:
        for ln in lines:
            f.write((ln if isinstance(ln, str) else json.dumps(ln)) + "\n")
    _update_manifest(out_root, feed_dir, batch_no, {"name": fname, "declared_rows": declared_rows if declared_rows is not None else len(lines),
                                   "landed_at": _landed(batch_no, lag_h)})
    return path


def write_meter_batch(out_root: str, batch_no: int) -> str:
    rows = generate_meter_rows(batch_no)
    return write_csv(out_root, FEED_A_DIR, batch_no, f"meter_readings_{batch_id(batch_no)}.csv", rows,
                     ["meter_id", "reading_ts", "kwh", "voltage", "region"])


def write_outage_batch(out_root: str, batch_no: int) -> str:
    rows = generate_outage_rows(batch_no)
    return write_jsonl(out_root, FEED_B_DIR, batch_no, f"outage_events_{batch_id(batch_no)}.json", rows)


def generate_normal_batches(out_root: str, batch_nos=(1, 2, 3)) -> list[dict]:
    """Write the clean daily batches (idempotent: same seed -> same bytes)."""
    summary = []
    for b in batch_nos:
        summary.append({"batch_id": batch_id(b), "meter_file": write_meter_batch(out_root, b),
                        "outage_file": write_outage_batch(out_root, b)})
    return summary


# --------------------------------------------------------------------------- fault batch
def build_fault_batch(out_root: str, batch_no: int = 4) -> list[dict]:
    """Batch 4: every fault type relevant to the theme, each tagged with the rule that
    MUST catch it. Returns the label list (also written to _fault_labels/)."""
    rng = random.Random(f"{SEED}-fault-{batch_no}")
    bid = batch_id(batch_no)
    day = batch_date(batch_no)
    labels: list[dict] = []

    def lab(feed, fault, rule, field, n):
        labels.append({"batch_id": bid, "feed": feed, "fault_type": fault, "expected_rule": rule,
                       "field": field, "expected_rows": n})

    # ---------------- FEED-A main file ----------------
    base = generate_meter_rows(batch_no)
    south = [i for i, r in enumerate(base) if r["region"] == "SOUTH"]
    drop = set(rng.sample(south, 70))                      # partial extract: 70 SOUTH meters never reported
    rows = [dict(r) for i, r in enumerate(base) if i not in drop]
    pool = list(range(len(rows)))
    rng.shuffle(pool)

    def take(n):
        return [pool.pop() for _ in range(n)]

    for i in take(12):
        rows[i]["kwh"] = str(-round(rng.uniform(0.5, 20), 2))
    for i, v in zip(take(3), ["120.0", "250.0", "999.0"]):
        rows[i]["kwh"] = v
    lab("FEED-A", "NEGATIVE_OR_IMPOSSIBLE_KWH", "range", "kwh", 15)
    for field, n in (("region", 4), ("meter_id", 1), ("reading_ts", 1), ("kwh", 1), ("voltage", 1)):
        for i in take(n):
            rows[i][field] = None
        lab("FEED-A", "NULL_MANDATORY_FIELD", "not_null", field, n)
    for i in take(3):
        rows[i]["kwh"] = "N/A"
    lab("FEED-A", "STRING_IN_NUMERIC_FIELD", "type_cast", "kwh", 3)
    for i in take(2):
        rows[i]["voltage"] = "23O.5"
    lab("FEED-A", "STRING_IN_NUMERIC_FIELD", "type_cast", "voltage", 2)
    for i in take(1):
        rows[i]["reading_ts"] = "yesterday"
    lab("FEED-A", "UNPARSEABLE_TIMESTAMP", "type_cast", "reading_ts", 1)
    for i in take(2):
        rows[i]["voltage"] = "400.0"
    lab("FEED-A", "IMPOSSIBLE_VOLTAGE", "range", "voltage", 2)
    for i in take(2):
        rows[i]["region"] = "ATLANTIS"
    lab("FEED-A", "UNKNOWN_REGION", "allowed_values", "region", 2)
    for i in take(1):
        rows[i]["meter_id"] = "MTR-ABC12"
    lab("FEED-A", "BAD_METER_ID_FORMAT", "pattern", "meter_id", 1)
    for i in take(2):
        rows[i]["reading_ts"] = "2027-03-01 00:00:00"
    lab("FEED-A", "FUTURE_TIMESTAMP", "future_timestamp", "reading_ts", 2)
    clean_idx = take(12)
    dups = [dict(rows[i]) for i in clean_idx]              # 12 EXACT duplicate rows
    lab("FEED-A", "EXACT_DUPLICATE_ROWS", "unique_key", "meter_id,reading_ts", 12)
    b3 = generate_meter_rows(3)
    replay = [dict(r) for r in rng.sample(b3, 4)]          # late re-delivery of already-published readings
    lab("FEED-A", "REPLAY_OF_PUBLISHED_IDENTICAL", "published_duplicate", "meter_id,reading_ts", 4)
    conflict = []
    for r in rng.sample([x for x in b3 if x["kwh"] <= 40], 3):
        r = dict(r)
        r["kwh"] = round(r["kwh"] + 5.0, 2)                # same key, different value
        conflict.append(r)
    lab("FEED-A", "CONFLICT_WITH_PUBLISHED", "published_conflict", "meter_id,reading_ts", 3)
    rows = rows + dups + replay + conflict
    rng.shuffle(rows)
    for r in rows:
        r["firmware_version"] = "FW-2.1.0"                 # SCHEMA DRIFT: new, undeclared column
    lab("FEED-A", "SCHEMA_DRIFT_NEW_COLUMN", "schema_extra_column", "*", len(rows))
    lab("FEED-A", "LATE_ARRIVING_FILE", "freshness_lag", "*", len(rows))
    main_name = f"meter_readings_{bid}.csv"
    write_csv(out_root, FEED_A_DIR, batch_no, main_name, rows,
              ["meter_id", "reading_ts", "kwh", "voltage", "region", "firmware_version"],
              lag_h=FAULT_LATE_LAG_H)

    # partner file: missing the mandatory `voltage` column and truncated vs its declared control total
    prow = []
    for k in range(20):
        region = REGIONS[k % 5]
        ts = day + timedelta(seconds=rng.randint(0, 86399))
        prow.append({"meter_id": f"MTR-{90001 + k:05d}", "reading_ts": ts.strftime(TS_FMT),
                     "kwh": round(_clip(rng.gauss(12, 3), 0.5, 50), 2), "region": region})
    write_csv(out_root, FEED_A_DIR, batch_no, f"meter_readings_{bid}_partner.csv", prow,
              ["meter_id", "reading_ts", "kwh", "region"], declared_rows=25)
    lab("FEED-A", "MISSING_MANDATORY_COLUMN", "schema_missing_column", "voltage", 20)
    lab("FEED-A", "TRUNCATED_FILE_VS_DECLARED_TOTAL", "control_total_mismatch", "*", 5)
    lab("FEED-A", "INCOMPLETE_BATCH_ROW_BAND", "row_band", "*", len(rows) + len(prow))

    # ---------------- FEED-B main file ----------------
    ob = generate_outage_rows(batch_no)
    orows = sorted(rng.sample(ob, 40), key=lambda r: r["event_id"])   # source dropped 20 of 60 events
    pool = list(range(len(orows)))
    rng.shuffle(pool)

    def otake(n):
        return [pool.pop() for _ in range(n)]

    for i, v in zip(otake(3), [0, 0, 999]):
        orows[i]["duration_min"] = v
    lab("FEED-B", "IMPOSSIBLE_DURATION", "range", "duration_min", 3)
    for i in otake(2):
        orows[i]["duration_min"] = "forty"
    lab("FEED-B", "STRING_IN_NUMERIC_FIELD", "type_cast", "duration_min", 2)
    for field, bad, rule, fault in (
        ("duration_min", None, "not_null", "NULL_MANDATORY_FIELD"), ("cause", None, "not_null", "NULL_MANDATORY_FIELD"),
        ("region", None, "not_null", "NULL_MANDATORY_FIELD"), ("event_id", None, "not_null", "NULL_MANDATORY_FIELD"),
        ("start_ts", None, "not_null", "NULL_MANDATORY_FIELD"),
        ("cause", "ALIEN", "allowed_values", "UNKNOWN_CAUSE"), ("region", "MARS", "allowed_values", "UNKNOWN_REGION"),
        ("event_id", "EVT-BAD", "pattern", "BAD_EVENT_ID_FORMAT"),
        ("start_ts", "later", "type_cast", "UNPARSEABLE_TIMESTAMP"),
        ("start_ts", "2027-01-01 00:00:00", "future_timestamp", "FUTURE_TIMESTAMP"),
    ):
        i = otake(1)[0]
        orows[i][field] = bad
        lab("FEED-B", fault, rule, field, 1)
    odup = [dict(orows[i]) for i in otake(3)]
    lab("FEED-B", "EXACT_DUPLICATE_ROWS", "unique_key", "event_id", 3)
    ob3 = generate_outage_rows(3)
    oreplay = [dict(r) for r in rng.sample(ob3, 2)]
    lab("FEED-B", "REPLAY_OF_PUBLISHED_IDENTICAL", "published_duplicate", "event_id", 2)
    oc = dict(rng.choice(ob3))
    oc["duration_min"] = oc["duration_min"] + 10 if oc["duration_min"] <= 380 else oc["duration_min"] - 10
    lab("FEED-B", "CONFLICT_WITH_PUBLISHED", "published_conflict", "event_id", 1)
    lines = [json.dumps(r) for r in orows + odup + oreplay + [oc]]
    lines.insert(rng.randint(0, len(lines)), '{"event_id": "EVT-20261218-9999", "region": "EAST", "start_ts": ')
    lab("FEED-B", "MALFORMED_JSON_RECORD", "malformed_record", "*", 1)
    lab("FEED-B", "LATE_ARRIVING_FILE", "freshness_lag", "*", len(lines))
    write_jsonl(out_root, FEED_B_DIR, batch_no, f"outage_events_{bid}.json", lines, lag_h=FAULT_LATE_LAG_H)

    prt = []
    for k in range(6):
        ts = day + timedelta(seconds=rng.randint(0, 86399))
        prt.append({"event_id": f"EVT-{day:%Y%m%d}-{901 + k:04d}", "region": rng.choice(REGIONS),
                    "start_ts": ts.strftime(TS_FMT), "duration_min": rng.randint(10, 200), "crew_id": f"CRW-{k:02d}"})
    write_jsonl(out_root, FEED_B_DIR, batch_no, f"outage_events_{bid}_partner.json", prt, declared_rows=8)
    lab("FEED-B", "MISSING_MANDATORY_COLUMN", "schema_missing_column", "cause", 6)
    lab("FEED-B", "SCHEMA_DRIFT_NEW_COLUMN", "schema_extra_column", "*", 6)
    lab("FEED-B", "TRUNCATED_FILE_VS_DECLARED_TOTAL", "control_total_mismatch", "*", 2)
    lab("FEED-B", "INCOMPLETE_BATCH_ROW_BAND", "row_band", "*", len(lines) + len(prt))

    ld = os.path.join(out_root, FAULT_LABEL_DIR)
    os.makedirs(ld, exist_ok=True)
    with open(os.path.join(ld, f"{bid}.json"), "w") as f:
        json.dump(labels, f, indent=1)
    return labels


if __name__ == "__main__":
    import sys
    root = sys.argv[1] if len(sys.argv) > 1 else "./_out"
    for s in generate_normal_batches(root):
        print(s)
    print(len(build_fault_batch(root)), "fault labels")
