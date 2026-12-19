"""Databricks-SDK helpers: create/find the SDP pipeline and the Lakeflow job, run a pipeline update and wait."""
from __future__ import annotations

import time

import audit_logger as al

PIPELINE_NAME = "de45_contract_pipeline"
JOB_NAME = "de45_daily_job"


def client():
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient()


def find_pipeline_id(w, name: str = PIPELINE_NAME):
    r = w.api_client.do("GET", "/api/2.0/pipelines", query={"filter": f"name LIKE '{name}'", "max_results": 10})
    for s in r.get("statuses", []):
        if s["name"] == name:
            return s["pipeline_id"]
    return None


def find_job_id(w, name: str = JOB_NAME):
    r = w.api_client.do("GET", "/api/2.1/jobs/list", query={"name": name, "limit": 5})
    for j in r.get("jobs", []):
        if j["settings"]["name"] == name:
            return j["job_id"]
    return None


def run_update(w, pipeline_id: str, full_refresh: bool = False, timeout_s: int = 1500, poll_s: int = 10) -> dict:
    """Start a triggered update and WAIT. Raises (classified) if the update does not COMPLETE."""
    u = w.api_client.do("POST", f"/api/2.0/pipelines/{pipeline_id}/updates", body={"full_refresh": full_refresh})
    uid = u["update_id"]
    t0, state = time.time(), None
    while time.time() - t0 < timeout_s:
        state = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/updates/{uid}")["update"]["state"]
        if state in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(poll_s)
    out = {"update_id": uid, "state": state, "seconds": round(time.time() - t0, 1)}
    if state != "COMPLETED":
        ev = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/events",
                             query={"max_results": 5, "order_by": "timestamp desc", "filter": f"level='ERROR' AND update_id='{uid}'"})
        msg = "; ".join((e.get("message") or "")[:400] for e in ev.get("events", [])[:3]) or f"update ended {state}"
        out["error"] = msg
        if "expectation" in msg.lower() or "bronze_feed_recognised" in msg:
            raise al.ContractBreachError(f"pipeline update {uid} FAILED on a FAIL-policy contract expectation: {msg}")
        if state == "FAILED" and any(h in msg.lower() for h in al._TRANSIENT_HINTS):
            raise al.TransientError(f"pipeline update {uid} failed transiently: {msg}")
        raise RuntimeError(f"pipeline update {uid} ended {state}: {msg}")
    return out
