"""Isolation-Forest risk scoring per region-day + honest evaluation.

Features (all z-scored with statistics from the TRAINING batches only):
  kwh_z            avg kWh per reading     (demand level)
  voltage_z        avg voltage             (power quality)
  reading_count_z  readings received       (telemetry completeness / comms loss)
  outage_z         outage events           (reliability)
Train on known-good batches B001-B002, score everything else. The ground-truth label table
is used ONLY for evaluation - it is never a model input.
"""
from __future__ import annotations

import hashlib

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from common import fq

FEATS = ["kwh_z", "voltage_z", "reading_count_z", "outage_z"]
RAW = {"kwh_z": "avg_kwh", "voltage_z": "avg_voltage", "reading_count_z": "reading_count", "outage_z": "outage_count"}
N_EST, SEED = 200, 45


def _features(g: pd.DataFrame, train_mask) -> pd.DataFrame:
    g = g.copy()
    for z, raw in RAW.items():
        x = pd.to_numeric(g[raw], errors="coerce")
        mu, sd = x[train_mask].mean(), x[train_mask].std(ddof=0)
        sd = sd if sd and sd > 1e-9 else 1.0
        g[z] = ((x - mu) / sd).fillna(0.0)          # missing avg (no readings) -> 0 here; reading_count_z carries the signal
    return g


def run_scoring(spark, contracts: dict, run_id: str) -> dict:
    pol = contracts["policy"]
    g = spark.table(fq("de45_gold_daily_ops")).toPandas()
    g["ops_date"] = pd.to_datetime(g["ops_date"])
    tr = spark.sql(f"""SELECT DISTINCT business_date FROM {fq('de45_batch_manifest')}
                       WHERE batch_id IN ({','.join("'" + b + "'" for b in pol['training_batches'])})""").toPandas()
    train_dates = set(pd.to_datetime(tr["business_date"]))
    train_mask = g["ops_date"].isin(train_dates)
    if train_mask.sum() < 5:
        raise RuntimeError("not enough training region-days; run batches B001-B002 first")
    g = _features(g, train_mask)
    X_tr = g.loc[train_mask, FEATS].values
    model = IsolationForest(n_estimators=N_EST, contamination="auto", random_state=SEED).fit(X_tr)
    ver = "iforest-" + hashlib.sha1((",".join(sorted(str(d.date()) for d in train_dates)) + f"|{N_EST}|{SEED}").encode()).hexdigest()[:8]

    sc = g.loc[~train_mask].copy()
    sc["risk_score"] = -model.score_samples(sc[FEATS].values)       # higher = more anomalous
    sc["risk_rank"] = sc["risk_score"].rank(ascending=False, method="first").astype(int)
    sc["top_feature"] = sc[FEATS].abs().idxmax(axis=1)
    sc["model_version"] = ver

    out = spark.createDataFrame(sc[["region", "ops_date", "risk_score", "risk_rank", "top_feature", *FEATS, "model_version"]]
                                .assign(ops_date=lambda d: d["ops_date"].dt.date, risk_score=lambda d: d["risk_score"].round(4),
                                        **{f: (lambda d, f=f: d[f].round(3)) for f in FEATS}))
    out.createOrReplaceTempView("_stg_scores")
    spark.sql(f"""MERGE INTO {fq('de45_anomaly_scores')} t USING (SELECT region, ops_date, risk_score, risk_rank, top_feature,
        kwh_z, voltage_z, reading_count_z, outage_z, model_version, current_timestamp() scored_at FROM _stg_scores) s
        ON t.region = s.region AND t.ops_date = s.ops_date WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

    # ------------------------------------------------------------ evaluation (honest, small-sample)
    gt = spark.table(fq("de45_anomaly_ground_truth")).toPandas()
    metrics = {}
    if len(gt):
        gt["ops_date"] = pd.to_datetime(gt["ops_date"])
        pos = {(r.region, r.ops_date) for r in gt.itertuples() if r.label == "ANOMALY"}
        day = sorted({d for _, d in pos})[0]
        sd_ = sc[sc["ops_date"] == day].sort_values("risk_score", ascending=False).reset_index(drop=True)
        ranks = {(r.region, r.ops_date): i + 1 for i, r in enumerate(sd_.itertuples())}
        known = [k for k in pos if k in ranks][0]
        rank = ranks[known]
        top5 = [(r.region, r.ops_date) for r in sd_.head(5).itertuples()]
        metrics["scored_region_days_on_labeled_day"] = float(len(sd_))
        metrics["known_outlier_rank"] = float(rank)
        metrics["known_outlier_in_top3"] = float(rank <= 3)
        metrics["precision_at_1"] = float(rank == 1)
        metrics["precision_at_5"] = float(sum(1 for k in top5 if k in pos) / 5.0)
        metrics["precision_at_5_ceiling"] = float(min(len(pos), 5) / 5.0)   # 1 positive / 5 slots = 0.2 is the max possible
        # baseline: naive max|z| rule
        base = sd_.assign(m=sd_[FEATS].abs().max(axis=1)).sort_values("m", ascending=False).reset_index(drop=True)
        metrics["baseline_maxabsz_rank"] = float(next(i + 1 for i, r in enumerate(base.itertuples()) if (r.region, r.ops_date) == known))
        # stability across random seeds
        rs = []
        for s in range(1, 8):
            m2 = IsolationForest(n_estimators=N_EST, contamination="auto", random_state=s).fit(X_tr)
            tmp = sc[sc["ops_date"] == day].copy()
            tmp["r"] = -m2.score_samples(tmp[FEATS].values)
            tmp = tmp.sort_values("r", ascending=False).reset_index(drop=True)
            rs.append(next(i + 1 for i, r in enumerate(tmp.itertuples()) if (r.region, r.ops_date) == known))
        metrics["seed_stability_worst_rank_of_7"] = float(max(rs))
        metrics["training_region_days"] = float(int(train_mask.sum()))
        rows = [(ver, k, float(v), None) for k, v in metrics.items()]
        spark.createDataFrame(rows, "model_version string, metric string, value double, detail string").createOrReplaceTempView("_stg_eval")
        spark.sql(f"""MERGE INTO {fq('de45_anomaly_eval')} t USING (SELECT model_version, metric, value, detail, current_timestamp() evaluated_at FROM _stg_eval) s
            ON t.model_version = s.model_version AND t.metric = s.metric WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    mlf = None
    try:                                         # MLOps trail (non-fatal)
        import mlflow
        with mlflow.start_run(run_name=f"de45-anomaly-{ver}") as r:
            mlflow.log_params({"n_estimators": N_EST, "random_state": SEED, "features": ",".join(FEATS),
                               "train_batches": ",".join(pol["training_batches"]), "run_id": run_id})
            mlflow.log_metrics({k: v for k, v in metrics.items()})
            mlf = r.info.run_id
    except Exception as e:  # noqa: BLE001
        mlf = f"mlflow-skipped: {type(e).__name__}"
    return {"model_version": ver, "scored": int(len(sc)), "metrics": metrics, "mlflow_run": mlf}
