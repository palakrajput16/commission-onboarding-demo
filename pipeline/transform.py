"""Types the data and splits it into valid, quarantined and out-of-scope rows."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def validate(df, config):
    fmt = config["date_format"]
    reps = list(config["plan"]["quarterly_quota"])
    typed = (df
        .withColumn("date_parsed", F.to_date(F.try_to_timestamp("close_date", F.lit(fmt))))
        .withColumn("amount_parsed", F.expr("try_cast(replace(amount, ',', '') as decimal(18,2))")))

    in_scope = typed.filter(F.col("status") == config["include_status"])
    excluded = typed.filter(F.col("status") != config["include_status"])

    first = Window.partitionBy("deal_id").orderBy("source_row")
    checked = (in_scope
        .withColumn("copy_number", F.row_number().over(first))
        .withColumn("reason",
            F.when(F.col("deal_id") == "", "missing deal id")
             .when(F.col("copy_number") > 1, "duplicate deal id")
             .when(~F.col("rep_id").isin(reps), "rep not on roster")
             .when(F.col("date_parsed").isNull(), "missing or invalid date")
             .when(F.col("amount_parsed").isNull() | (F.col("amount_parsed") <= 0), "invalid amount")))

    valid = checked.filter(F.col("reason").isNull()).select(
        "deal_id", "rep_id", F.col("date_parsed").alias("close_date"),
        F.col("amount_parsed").alias("amount"))
    quarantine = checked.filter(F.col("reason").isNotNull()).select(
        "source_row", "deal_id", "rep_id", "close_date", "amount", "reason")
    return valid, quarantine, excluded
