"""Marginal two-tier plan: base rate up to quota, accelerator rate only above it.

Assumes all deals fall in one quarter and one currency.
"""
from pyspark.sql import functions as F

def payouts(spark, valid, config):
    plan = config["plan"]
    quota = spark.createDataFrame(
        [(rep, float(q)) for rep, q in plan["quarterly_quota"].items()], ["rep_id", "quota"])
    sales = valid.groupBy("rep_id").agg(F.count("*").alias("deals"), F.sum("amount").alias("sales"))
    base, acc = plan["base_rate"], plan["accelerator_rate"]
    return (quota.join(sales, "rep_id", "left").fillna(0, ["deals", "sales"])
        .withColumn("attainment_pct", F.round(F.col("sales") / F.col("quota") * 100, 1))
        .withColumn("base_pay", F.round(F.least("sales", "quota") * F.lit(base), 2))
        .withColumn("accelerator_pay",
            F.round(F.greatest(F.col("sales") - F.col("quota"), F.lit(0)) * F.lit(acc), 2))
        .withColumn("total_payout", F.round(F.col("base_pay") + F.col("accelerator_pay"), 2))
        .orderBy("rep_id"))
