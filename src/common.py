"""Shared constants and helpers for the DE-045 data-contract platform."""
from __future__ import annotations

import hashlib
import os
import re

import yaml

CATALOG = "mahendra_m"
SCHEMA = "utilities_data_contracts"       # business-level schema
VOLUME = "grid_landing_zone"              # business-level landing volume
ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
FAULT_LABEL_DIR = "_fault_labels"         # evaluation-only sidecar, never read by the pipeline

_HERE = os.path.dirname(os.path.abspath(__file__))
CONTRACT_PATH = os.path.join(_HERE, "..", "config", "contracts.yaml")


def fq(table: str) -> str:
    return f"{CATALOG}.{SCHEMA}.{table}"


def load_contracts(path: str | None = None) -> dict:
    with open(path or CONTRACT_PATH) as f:
        return yaml.safe_load(f)


def sql_str(v) -> str:
    """SQL string literal (NULL-safe)."""
    if v is None:
        return "NULL"
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def sha256_file(path: str, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def batch_id_from_path(path: str) -> str | None:
    m = re.search(r"batch_id=([A-Za-z0-9_\-]+)", path.replace("\\", "/"))
    return m.group(1) if m else None


SPARK_TYPES = {"string": "STRING", "double": "DOUBLE", "timestamp": "TIMESTAMP",
               "bigint": "BIGINT", "int": "INT"}
