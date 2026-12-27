import json
from decimal import Decimal
import pytest
from pipeline.commission import payouts
from pipeline.ingest import SchemaDrift, check_drift, read_raw
from pipeline.run import ROOT, get_spark, run_customer
from scripts import make_data

def load(name):
    return json.loads((ROOT / "configs" / f"{name}.json").read_text())

@pytest.fixture(scope="session")
def spark():
    return get_spark()

@pytest.fixture(scope="session")
def data(tmp_path_factory):
    folder = tmp_path_factory.mktemp("data")
    make_data.write(folder)
    return folder

@pytest.mark.parametrize("name", ["acme", "globex", "initech"])
def test_planted_faults_are_caught(spark, data, name):
    counts, _, bad = run_customer(spark, load(name), data)
    assert sorted(bad.reason) == sorted([
        "rep not on roster", "invalid amount", "missing or invalid date",
        "missing deal id", "duplicate deal id"])
    assert counts["input"] == 201

def test_accelerator_applies_only_above_quota(spark):
    valid = spark.createDataFrame(
        [("d1", "R1", Decimal("1500.00")), ("d2", "R2", Decimal("400.00"))],
        "deal_id string, rep_id string, amount decimal(18,2)")
    config = {"plan": {"base_rate": 0.1, "accelerator_rate": 0.2,
                       "quarterly_quota": {"R1": 1000, "R2": 1000, "R3": 1000}}}
    total = payouts(spark, valid, config).toPandas().set_index("rep_id").total_payout
    assert float(total["R1"]) == 200.0   # 1000 at 10% plus 500 at 20%
    assert float(total["R2"]) == 40.0
    assert float(total["R3"]) == 0.0     # no deals, still gets a statement

def test_renamed_column_stops_the_run(data):
    config = load("acme")
    raw = read_raw(config, data).rename(columns={"value": "deal_value"})
    with pytest.raises(SchemaDrift, match="deal_value"):
        check_drift(raw, config)
