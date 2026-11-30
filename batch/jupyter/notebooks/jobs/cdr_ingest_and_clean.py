"""
CDR Ingest & Clean (Spark batch job)
====================================
Step 1 of the Airflow pipeline "cdr_batch_pipeline".

Reads the raw CDR CSV files from HDFS, cleans them, anonymizes personal
identifiers with salted SHA-256, and saves the result as the Hive table
"algerie_telecom_cdr.cdr_anonymized" (Parquet, partitioned by CDR_DAY).
Notebook 02 and the feature-engineering job both read this table.

Cleaning rules
--------------
1. Column names: dots and spaces become underscores (e.g. "Call.Type" -> "Call_Type").
2. Text values are trimmed; empty strings become NULL.
3. Exact duplicate rows are removed.
4. START_DATE (yyyyMMddHHmmss) is parsed; rows without a valid timestamp are dropped.
5. ACTUAL_USAGE and DEBIT_AMOUNT become numbers; negative usage is dropped.
6. CDR_DAY (yyyyMMdd) is filled from START_DATE when it is missing.
7. Personal identifiers (PRI_IDENTITY, MSISDN, ...) are replaced by <column>_HASH.

Run it by hand inside the spark-master container:
    spark-submit /opt/spark-apps/jobs/cdr_ingest_and_clean.py \
        --input hdfs://namenode:9000/data/raw
"""

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Columns that identify a person. Any that exist in the data are hashed.
PII_COLUMNS = [
    "PRI_IDENTITY", "MSISDN", "IMSI", "IMEI",
    "CallingPartyNumber", "CalledPartyNumber",
    "CALLING_NUMBER", "CALLED_NUMBER",
]


def parse_args():
    parser = argparse.ArgumentParser(description="Ingest, clean and anonymize raw CDR files.")
    parser.add_argument("--input", default="hdfs://namenode:9000/data/raw",
                        help="HDFS folder (or file) with the raw CDR CSV files")
    parser.add_argument("--database", default="algerie_telecom_cdr", help="Hive database")
    parser.add_argument("--table", default="cdr_anonymized", help="Output Hive table")
    return parser.parse_args()


def build_spark():
    return (
        SparkSession.builder
        .appName("CDR Ingest and Clean")
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
        .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .enableHiveSupport()
        .getOrCreate()
    )


def main():
    args = parse_args()
    salt = os.getenv("CDR_HASH_SALT", "random_salt_2025")  # set your own salt in production
    spark = build_spark()

    # ------------------------------------------------------------------
    # 1. Read raw CSV files
    # ------------------------------------------------------------------
    raw = (
        spark.read
        .option("header", True)
        .option("recursiveFileLookup", True)
        .csv(args.input)
    )
    raw_count = raw.count()
    print(f"[ingest] Read {raw_count:,} raw rows from {args.input}")
    if raw_count == 0:
        raise SystemExit(f"No CDR rows found in {args.input}. Did you copy the CSV files into HDFS?")

    # ------------------------------------------------------------------
    # 2. Standardize column names and trim text
    # ------------------------------------------------------------------
    df = raw
    for name in df.columns:
        clean_name = name.strip().replace(".", "_").replace(" ", "_")
        df = df.withColumnRenamed(name, clean_name)
    for name in df.columns:
        trimmed = F.trim(F.col(name))
        df = df.withColumn(name, F.when(trimmed == "", None).otherwise(trimmed))

    # ------------------------------------------------------------------
    # 3. Remove duplicates and rows without a valid start time
    # ------------------------------------------------------------------
    df = df.dropDuplicates()
    after_dedup = df.count()

    if "START_DATE" not in df.columns:
        raise SystemExit("Column START_DATE is missing; cannot parse call timestamps.")
    df = df.withColumn("call_timestamp", F.to_timestamp("START_DATE", "yyyyMMddHHmmss"))
    df = df.filter(F.col("call_timestamp").isNotNull())

    # ------------------------------------------------------------------
    # 4. Numeric columns and CDR_DAY
    # ------------------------------------------------------------------
    for numeric in ("ACTUAL_USAGE", "DEBIT_AMOUNT"):
        if numeric in df.columns:
            df = df.withColumn(numeric, F.col(numeric).cast("double"))
    if "ACTUAL_USAGE" in df.columns:
        df = df.filter(F.col("ACTUAL_USAGE").isNull() | (F.col("ACTUAL_USAGE") >= 0))

    if "CDR_DAY" in df.columns:
        df = df.withColumn(
            "CDR_DAY",
            F.coalesce(F.col("CDR_DAY"), F.date_format("call_timestamp", "yyyyMMdd")),
        )
    else:
        df = df.withColumn("CDR_DAY", F.date_format("call_timestamp", "yyyyMMdd"))

    # ------------------------------------------------------------------
    # 5. Anonymize personal identifiers (salted SHA-256)
    # ------------------------------------------------------------------
    hashed = []
    for column in PII_COLUMNS:
        if column in df.columns:
            df = df.withColumn(
                f"{column}_HASH",
                F.when(F.col(column).isNull(), None)
                 .otherwise(F.sha2(F.concat(F.lit(salt), F.col(column)), 256)),
            ).drop(column)
            hashed.append(column)
    print(f"[ingest] Anonymized columns: {hashed or 'none found'}")

    # ------------------------------------------------------------------
    # 6. Save as a partitioned Hive table
    # ------------------------------------------------------------------
    clean_count = df.count()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {args.database}")
    (
        df.write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("CDR_DAY")
        .saveAsTable(f"{args.database}.{args.table}")
    )

    print("[ingest] ---------------- summary ----------------")
    print(f"[ingest] raw rows            : {raw_count:,}")
    print(f"[ingest] after de-duplication: {after_dedup:,}")
    print(f"[ingest] clean rows saved    : {clean_count:,}")
    print(f"[ingest] dropped             : {raw_count - clean_count:,}")
    print(f"[ingest] table               : {args.database}.{args.table}")
    spark.stop()


if __name__ == "__main__":
    main()
