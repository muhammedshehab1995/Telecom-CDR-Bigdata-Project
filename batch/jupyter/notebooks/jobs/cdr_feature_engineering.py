"""
CDR Feature Engineering (Spark batch job)
=========================================
Step 2 of the Airflow pipeline "cdr_batch_pipeline".

Reads the clean table "algerie_telecom_cdr.cdr_anonymized" (built by
cdr_ingest_and_clean.py) and builds two analytics tables:

  cdr_hourly_features     one row per day + hour: volume, users, cells,
                          success/failure rates, durations, revenue, and
                          spike detection (z-score against the day's average)
  cdr_hourly_service_mix  one row per day + hour + service category

Both tables are saved in Hive and exported as Parquet to
/opt/spark-apps/exports/analytics/ (the batch/jupyter/notebooks/exports
folder on your machine). The Airflow S3 task uploads that folder to the
"analytics/" zone of the data lake.

Run it by hand inside the spark-master container:
    spark-submit /opt/spark-apps/jobs/cdr_feature_engineering.py
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

SPIKE_ZSCORE = 2.0  # an hour this many standard deviations above the daily mean is a spike


def parse_args():
    parser = argparse.ArgumentParser(description="Build hourly CDR feature tables.")
    parser.add_argument("--database", default="algerie_telecom_cdr", help="Hive database")
    parser.add_argument("--source-table", default="cdr_anonymized", help="Clean input table")
    parser.add_argument("--export-dir", default="file:///opt/spark-apps/exports/analytics",
                        help="Where to write Parquet copies for S3 / Power BI")
    return parser.parse_args()


def build_spark():
    return (
        SparkSession.builder
        .appName("CDR Feature Engineering")
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .enableHiveSupport()
        .getOrCreate()
    )


def count_if(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


def main():
    args = parse_args()
    spark = build_spark()
    spark.sql(f"USE {args.database}")

    df = spark.table(args.source_table)
    cols = set(df.columns)
    print(f"[features] Read {df.count():,} rows from {args.database}.{args.source_table}")

    # ------------------------------------------------------------------
    # 1. Time columns
    # ------------------------------------------------------------------
    if "call_timestamp" not in cols:
        df = df.withColumn("call_timestamp", F.to_timestamp("START_DATE", "yyyyMMddHHmmss"))
    df = (
        df.withColumn("call_hour", F.hour("call_timestamp"))
          .withColumn("call_date", F.to_date("call_timestamp"))
          .withColumn("hour_key", F.concat_ws("_", F.col("CDR_DAY"), F.lpad(F.col("call_hour").cast("string"), 2, "0")))
    )

    # ------------------------------------------------------------------
    # 2. Hourly aggregation (uses only the columns that exist)
    # ------------------------------------------------------------------
    usage = F.col("ACTUAL_USAGE") if "ACTUAL_USAGE" in cols else F.lit(None).cast("double")
    revenue = F.col("DEBIT_AMOUNT") if "DEBIT_AMOUNT" in cols else F.lit(0.0)
    user_col = next((c for c in ("PRI_IDENTITY_HASH", "MSISDN_HASH") if c in cols), None)

    metrics = [
        F.count("*").alias("total_calls"),
        count_if(usage > 0).alias("successful_calls"),
        count_if(usage == 0).alias("failed_calls"),
        F.sum(usage).alias("total_duration_seconds"),
        F.avg(usage).alias("avg_duration"),
        F.expr("percentile_approx(ACTUAL_USAGE, 0.95)").alias("p95_duration")
        if "ACTUAL_USAGE" in cols else F.lit(None).cast("double").alias("p95_duration"),
        F.sum(revenue).alias("total_revenue"),
        count_if(revenue > 0).alias("paid_calls"),
    ]
    if user_col:
        metrics.append(F.countDistinct(user_col).alias("unique_users"))
    if "CallingCellID" in cols:
        metrics.append(F.countDistinct("CallingCellID").alias("active_cells"))
    if "RoamState" in cols:
        metrics.append(count_if(F.col("RoamState").isNotNull() & (F.col("RoamState") != "0")).alias("roaming_calls"))

    hourly = df.groupBy("CDR_DAY", "call_date", "call_hour", "hour_key").agg(*metrics)

    # ------------------------------------------------------------------
    # 3. Derived features: rates, hour-over-hour change, spike detection
    # ------------------------------------------------------------------
    day_window = Window.partitionBy("CDR_DAY")
    order_window = Window.partitionBy("CDR_DAY").orderBy("call_hour")

    features = (
        hourly
        .withColumn("success_rate", F.round(F.col("successful_calls") / F.col("total_calls"), 4))
        .withColumn("failure_rate", F.round(F.col("failed_calls") / F.col("total_calls"), 4))
        .withColumn("revenue_per_call", F.round(F.col("total_revenue") / F.col("total_calls"), 4))
        .withColumn("prev_hour_calls", F.lag("total_calls").over(order_window))
        .withColumn("calls_change_pct",
                    F.round((F.col("total_calls") - F.col("prev_hour_calls")) / F.col("prev_hour_calls") * 100, 2))
        .withColumn("daily_avg_calls", F.avg("total_calls").over(day_window))
        .withColumn("daily_stddev_calls", F.stddev("total_calls").over(day_window))
        .withColumn("call_volume_zscore",
                    F.round((F.col("total_calls") - F.col("daily_avg_calls")) / F.col("daily_stddev_calls"), 3))
        .withColumn("is_spike_hour", F.coalesce(F.col("call_volume_zscore") > SPIKE_ZSCORE, F.lit(False)))
        .withColumn("is_night_hour", F.col("call_hour").between(0, 5))
        .orderBy("CDR_DAY", "call_hour")
    )

    # ------------------------------------------------------------------
    # 4. Service mix per hour
    # ------------------------------------------------------------------
    tables = {"cdr_hourly_features": features}
    if "SERVICE_CATEGORY" in cols:
        tables["cdr_hourly_service_mix"] = (
            df.groupBy("CDR_DAY", "call_hour", "SERVICE_CATEGORY")
              .agg(F.count("*").alias("events"),
                   F.sum(usage).alias("total_usage"),
                   F.sum(revenue).alias("total_revenue"))
              .orderBy("CDR_DAY", "call_hour", "SERVICE_CATEGORY")
        )

    # ------------------------------------------------------------------
    # 5. Save to Hive and export Parquet for S3 / Power BI
    # ------------------------------------------------------------------
    for name, table in tables.items():
        table.write.mode("overwrite").format("parquet").saveAsTable(f"{args.database}.{name}")
        table.coalesce(1).write.mode("overwrite").parquet(f"{args.export_dir}/{name}")
        print(f"[features] Saved {args.database}.{name} ({table.count():,} rows) "
              f"and exported to {args.export_dir}/{name}")

    spikes = features.filter("is_spike_hour").select("CDR_DAY", "call_hour", "total_calls", "call_volume_zscore")
    print(f"[features] Spike hours found: {spikes.count()}")
    spikes.show(24, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
