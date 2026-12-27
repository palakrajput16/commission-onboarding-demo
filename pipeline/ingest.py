"""Reads a customer's source and renames its columns to one common schema.

Files are read with pandas, which is fine at demo size. At real volume,
swap the CSV and JSON readers for spark.read.
"""
import json
import urllib.request
from pathlib import Path
import pandas as pd

FIELDS = ["deal_id", "rep_id", "close_date", "amount", "status"]

class SchemaDrift(Exception):
    pass

def read_raw(config, data_dir, api_url=None):
    kind, name = config["source"]["type"], config["source"]["path"]
    if kind == "csv":
        return pd.read_csv(Path(data_dir) / name, dtype=str, keep_default_na=False)
    if kind == "excel":
        return pd.read_excel(Path(data_dir) / name, dtype=str, keep_default_na=False)
    if kind == "api":
        if api_url:
            with urllib.request.urlopen(f"{api_url}/{name}", timeout=10) as resp:
                payload = json.load(resp)
        else:
            payload = json.loads((Path(data_dir) / name).read_text())
        return pd.DataFrame(payload["results"]).astype(str)
    raise ValueError(f"Unknown source type: {kind}")

def check_drift(raw, config):
    expected = set(config["columns"].values())
    missing = sorted(expected - set(raw.columns))
    if missing:
        new = sorted(set(raw.columns) - expected)
        raise SchemaDrift(f"{config['customer']}: missing {missing}, unrecognised {new}")

def ingest(spark, config, data_dir, api_url=None):
    raw = read_raw(config, data_dir, api_url)
    check_drift(raw, config)
    mapped = pd.DataFrame({f: raw[config["columns"][f]].astype(str).str.strip() for f in FIELDS})
    mapped["source_row"] = range(1, len(mapped) + 1)
    return spark.createDataFrame(mapped)
