"""Runs every customer in configs/ and writes payout, quarantine and summary files."""
import json
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession

from pipeline.commission import payouts
from pipeline.ingest import ingest
from pipeline.transform import validate
from scripts import make_data, mock_api

ROOT = Path(__file__).resolve().parents[1]

def get_spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return SparkSession.builder.appName("onboarding-demo").getOrCreate()

def run_customer(spark, config, data_dir, api_url=None):
    df = ingest(spark, config, data_dir, api_url)
    valid, quarantine, excluded = validate(df, config)
    counts = {"input": df.count(), "valid": valid.count(),
              "quarantined": quarantine.count(), "excluded": excluded.count()}
    if counts["input"] != counts["valid"] + counts["quarantined"] + counts["excluded"]:
        raise RuntimeError(f"Rows do not reconcile: {counts}")
    return counts, payouts(spark, valid, config).toPandas(), quarantine.toPandas()

def main(spark=None, out_dir=ROOT / "out", use_api=True):
    spark = spark or get_spark()
    data_dir, out_dir = ROOT / "data", Path(out_dir)
    make_data.write(data_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    server, url = mock_api.start(data_dir) if use_api else (None, None)
    lines = ["| Customer | Input | Paid on | Quarantined | Not closed |", "|---|---|---|---|---|"]
    try:
        for path in sorted((ROOT / "configs").glob("*.json")):
            config = json.loads(path.read_text())
            name = config["customer"]
            c, pay, bad = run_customer(spark, config, data_dir, url)
            pay.to_csv(out_dir / f"{name}_payouts.csv", index=False)
            bad.sort_values("source_row").to_csv(out_dir / f"{name}_quarantine.csv", index=False)
            lines.append(f"| {name} | {c['input']} | {c['valid']} | {c['quarantined']} | {c['excluded']} |")
    finally:
        if server:
            server.shutdown()
    summary = "\n".join(lines)
    (out_dir / "summary.md").write_text(summary + "\n")
    print(summary)

if __name__ == "__main__":
    main()
