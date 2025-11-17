# src/local_pipeline_spark.py
import argparse
import os
from typing import List, Tuple
import sys
import random  # for random case selection
import pandas as pd
import requests  # for API calls

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F, types as T

from pandas_gbq import to_gbq


# ------------------------------
# CSV source (Windows-friendly)
# ------------------------------
def load_csvs_spark(spark: SparkSession, in_dir: str):
    """
    Local-friendly CSV loader for Windows:
    - Uses pandas to read CSVs (normal file I/O, no Hadoop/winutils)
    - Then converts to a Spark DataFrame
    """

    all_pandas = []

    # Walk the folder and read all .csv files inside in_dir
    for root, dirs, files in os.walk(in_dir):
        for name in files:
            if name.lower().endswith(".csv"):
                path = os.path.join(root, name)
                print(f"Loading CSV: {path}")
                pdf = pd.read_csv(path)
                all_pandas.append(pdf)

    if not all_pandas:
        raise SystemExit(f"No CSV files found under: {in_dir}")

    combined = pd.concat(all_pandas, ignore_index=True)

    # Ensure required columns exist
    required_cols = ["patient_id", "ts", "hr", "spo2", "sbp", "dbp"]
    missing = [c for c in required_cols if c not in combined.columns]
    if missing:
        raise SystemExit(f"CSV missing required columns: {missing}")

    # Parse timestamp column
    combined["ts"] = pd.to_datetime(combined["ts"], errors="coerce")
    combined = combined.dropna(subset=["patient_id", "ts", "hr", "spo2", "sbp", "dbp"])

    # Create Spark DataFrame from pandas
    df = spark.createDataFrame(combined)

    # Make sure ts is a Spark timestamp
    df = df.withColumn("ts", F.to_timestamp("ts"))

    return df


# ------------------------------
# VitalDB source
# ------------------------------
def load_vitaldb_spark(spark: SparkSession, case_ids: List[int]):
    import vitaldb

    all_pandas = []
    tracks = ['HR', 'SPO2', 'NIBP_SYS', 'NIBP_DIA']

    print(f"Loading VitalDB cases {case_ids} ...")
    for cid in case_ids:
        try:
            vf = vitaldb.VitalFile(cid, tracks)
            pdf = vf.to_pandas(tracks, interval=1, return_datetime=True)

            pdf = pdf.rename(columns={
                pdf.columns[0]: 'ts',
                'HR': 'hr',
                'SPO2': 'spo2',
                'NIBP_SYS': 'sbp',
                'NIBP_DIA': 'dbp'
            })
            pdf['patient_id'] = f"p_{cid:03d}"
            pdf = (
                pdf[['patient_id', 'ts', 'hr', 'spo2', 'sbp', 'dbp']]
                .dropna(how='all', subset=['hr', 'spo2', 'sbp', 'dbp'])
            )

            print(f"  ✅ Case {cid}: {len(pdf)} rows loaded")
            all_pandas.append(pdf)

        except Exception as e:
            print(f"  ⚠️ Skipping case {cid}: {e}")

    if not all_pandas:
        raise SystemExit("No valid VitalDB cases found.")

    combined = pd.concat(all_pandas, ignore_index=True)

    combined["ts"] = pd.to_datetime(
        combined["ts"], utc=True, errors="coerce"
    ).dt.tz_localize(None)

    combined = combined.dropna(subset=["ts"])

    df = spark.createDataFrame(combined)
    df = df.withColumn("ts", F.to_timestamp("ts"))
    return df


# ------------------------------
# API source
# ------------------------------
def load_api_spark(spark: SparkSession, api_url: str):
    """
    Load vitals data from an HTTP API.

    Expected JSON shape (default assumption):
    [
      {
        "patient_id": "p_001",
        "ts": "2024-01-01T12:00:01Z",
        "hr": 80,
        "spo2": 98,
        "sbp": 120,
        "dbp": 80
      },
      ...
    ]

    If your API returns something like {"items": [...]},
    you can adapt the code below.
    """

    headers = {
        "Accept": "application/json",
        # Add auth here if needed, e.g.:
        # "Authorization": f"Bearer {token}",
    }

    print(f"Calling API: {api_url}")
    resp = requests.get(api_url, headers=headers, timeout=60)
    resp.raise_for_status()

    data = resp.json()

    # If API returns {"items": [...]}, adapt like this:
    # if isinstance(data, dict) and "items" in data:
    #     data = data["items"]

    if not isinstance(data, list):
        raise ValueError("Expected API to return a JSON array (list of rows).")

    pdf = pd.DataFrame(data)

    # If your API uses different field names, rename here, e.g.:
    # pdf = pdf.rename(columns={"heart_rate": "hr"})

    required_cols = ["patient_id", "ts", "hr", "spo2", "sbp", "dbp"]
    missing = [c for c in required_cols if c not in pdf.columns]
    if missing:
        raise ValueError(f"API response missing required columns: {missing}")

    pdf["ts"] = pd.to_datetime(pdf["ts"], utc=True, errors="coerce").dt.tz_localize(None)
    pdf = pdf.dropna(subset=["patient_id", "ts", "hr", "spo2", "sbp", "dbp"])

    print(f"✅ API rows loaded: {len(pdf)}")

    df = spark.createDataFrame(pdf)
    df = df.withColumn("ts", F.to_timestamp("ts"))
    return df


# ------------------------------
# Minute aggregation + scoring
# ------------------------------
def compute_minute_aggs_spark(df):
    df = df.withColumn("window_start", F.date_trunc("minute", F.col("ts")))

    grouped = (
        df.groupBy("patient_id", "window_start")
          .agg(
              F.avg("hr").alias("hr_mean"),
              F.min("spo2").alias("spo2_min"),
              F.avg("sbp").alias("sbp_mean"),
              F.avg("dbp").alias("dbp_mean"),
          )
    )

    w = Window.partitionBy("patient_id").orderBy("window_start")

    grouped = (
        grouped.withColumn("prev_spo2_min", F.lag("spo2_min", 1).over(w))
               .withColumn(
                   "spo2_drop",
                   F.greatest(F.lit(0.0),
                              F.col("prev_spo2_min") - F.col("spo2_min"))
               )
               .drop("prev_spo2_min")
    )

    # Scoring rules
    spo2_score = F.when(F.col("spo2_min") < 92, 40) \
                   .when(F.col("spo2_min") < 94, 20).otherwise(0)
    hr_score = F.when(F.col("hr_mean") > 110, 20) \
                 .when(F.col("hr_mean") > 100, 10).otherwise(0)
    sbp_score = F.when(F.col("sbp_mean") < 90, 20).otherwise(0)
    drop_score = F.when(F.col("spo2_drop") >= 3, 20).otherwise(0)

    grouped = grouped.withColumn(
        "score",
        F.least(F.lit(100),
                spo2_score + hr_score + sbp_score + drop_score)
    )

    grouped = (
        grouped.withColumn("low_spo2", F.col("spo2_min") < 94)
               .withColumn("tachycardia", F.col("hr_mean") > 100)
               .withColumn("hypotension", F.col("sbp_mean") < 90)
               .withColumn("spo2_trend", F.col("spo2_drop") >= 3)
    )

    grouped = (
        grouped.withColumn("window_end", F.expr("window_start + INTERVAL 1 MINUTE"))
               .withColumn("date", F.date_format("window_start", "yyyy-MM-dd"))
               .withColumn("hour", F.date_format("window_start", "HH"))
    )

    final_cols = [
        "patient_id", "window_start", "window_end",
        "hr_mean", "spo2_min", "sbp_mean", "dbp_mean", "spo2_drop",
        "score", "low_spo2", "tachycardia", "hypotension", "spo2_trend",
        "date", "hour"
    ]
    return grouped.select(*final_cols)


# ------------------------------
# Parquet output
# ------------------------------
def write_partitioned_parquet_spark(agg_df, out_root: str):
    """
    In cloud / Linux: write proper partitioned Parquet with Spark.
    On Windows (local dev): skip Parquet write to avoid HADOOP_HOME / winutils issues.
    """
    if sys.platform.startswith("win"):
        print("ℹ️  Windows detected – skipping Spark Parquet write (HADOOP_HOME / winutils issue).")
        print("    Aggregation and scoring are complete; use show() or toPandas() to inspect results locally.")
        return

    # Cloud / Linux path – real partitioned lake write
    out_path = os.path.join(out_root, "data", "lake", "vitals_agg")
    (
        agg_df.write.mode("overwrite")
              .partitionBy("date", "hour")
              .parquet(out_path)
    )
    print(f"Parquet written under: {out_path}")


# ------------------------------
# BigQuery output
# ------------------------------
def write_to_bigquery(agg_df,
                      project_id: str,
                      dataset: str,
                      table: str,
                      mode: str = "replace"):
    """
    mode: "replace" = overwrite entire table
          "append"  = add new rows
    """
    agg_pd = agg_df.toPandas()
    dest_table = f"{dataset}.{table}"

    print(f"Loading {len(agg_pd)} rows into BigQuery table {dest_table} ...")

    to_gbq(
        dataframe=agg_pd,
        destination_table=dest_table,
        project_id=project_id,
        if_exists=mode,  # "replace" or "append"
    )

    print("✅ BigQuery load complete.")


# ------------------------------
# VitalDB pipeline helper (for Cloud Function / random cases)
# ------------------------------
def run_vitaldb_pipeline(
    case_count: int,
    bq_project: str,
    bq_dataset: str,
    bq_table: str,
    bq_mode: str = "append",
) -> Tuple[pd.DataFrame, List[int]]:
    """
    Run the VitalDB -> Spark -> BigQuery pipeline for `case_count` random cases.
    Returns:
      - aggregated pandas DataFrame
      - list of chosen VitalDB case IDs
    """

    # 1. Start Spark
    spark = (
        SparkSession.builder
        .appName("health-stream-spark-vitaldb")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )

    spark = (
        SparkSession.builder
        .appName("health-stream-spark-vitaldb-api")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        # 👇 force driver to bind to IPv4 localhost
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        # 👇 disable Spark UI (not needed in Cloud Run, avoids port binding issues)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    # 2. Pick random case IDs (assume VitalDB case IDs in some range; adjust as needed)
    max_case_id = 6388  # this is an example upper bound, adjust if needed
    case_ids = random.sample(range(1, max_case_id + 1), case_count)
    print(f"🎲 Random VitalDB cases chosen: {case_ids}")

    # 3. Load raw data from VitalDB library
    df = load_vitaldb_spark(spark, case_ids)

    # 4. Aggregate to per-minute vitals + score
    agg = compute_minute_aggs_spark(df)
    print("\n=== Aggregation complete (VitalDB random cases) ===")
    print(f"Minutes generated: {agg.count()}")

    # Log average score per patient
    avg_scores = (
        agg.groupBy("patient_id")
           .agg(F.round(F.avg("score"), 1).alias("avg_score"))
           .orderBy("patient_id")
    )
    avg_scores.show()

    # 5. Write to BigQuery (usually "append" for repeated calls)
    write_to_bigquery(
        agg_df=agg,
        project_id=bq_project,
        dataset=bq_dataset,
        table=bq_table,
        mode=bq_mode,
    )

    # 6. Convert to pandas and stop Spark
    agg_pd = agg.toPandas()
    spark.stop()

    return agg_pd, case_ids


# ------------------------------
# Main (for local testing)
# ------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["csv", "vitaldb", "api"], default="vitaldb")
    ap.add_argument("--case_id", type=str, default="6")  # used only if you want manual IDs
    ap.add_argument("--case_count", type=int, default=5)  # for random vitaldb cases
    ap.add_argument("--in_dir", default="src/data/raw")
    ap.add_argument("--out_dir", default=".")
    ap.add_argument("--app_name", default="health-stream-spark")

    # API options
    ap.add_argument(
        "--api_url",
        default=None,
        help="HTTP URL to load vitals data from when --source=api",
    )

    # BigQuery options
    ap.add_argument(
        "--bq_project",
        default=os.environ.get("BQ_PROJECT", "bigdata-vitals-analysis"),
    )
    ap.add_argument(
        "--bq_dataset",
        default=os.environ.get("BQ_DATASET", "vitals_dataset"),
    )
    ap.add_argument(
        "--bq_table",
        default=os.environ.get("BQ_TABLE", "vitals_agg"),
    )
    ap.add_argument(
        "--bq_mode",
        default=os.environ.get("BQ_MODE", "append"),
        choices=["replace", "append"],
    )

    args = ap.parse_args()

    # --- Path 1: VitalDB (random cases) ---
    if args.source == "vitaldb":
        agg_pd, case_ids = run_vitaldb_pipeline(
            case_count=args.case_count,
            bq_project=args.bq_project,
            bq_dataset=args.bq_dataset,
            bq_table=args.bq_table,
            bq_mode=args.bq_mode,
        )
        print(f"\n✅ Finished VitalDB pipeline. Random cases loaded: {case_ids}")
        print(f"Total aggregated rows: {len(agg_pd)}")
        return

    # --- For local-only CSV/API testing, keep previous behavior ---

    spark = (
        SparkSession.builder
            .appName(args.app_name)
            .master("local[*]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .getOrCreate()
    )

    # Load raw data
    if args.source == "csv":
        df = load_csvs_spark(spark, args.in_dir)

    elif args.source == "api":
        if not args.api_url:
            raise SystemExit("ERROR: --api_url is required when --source=api")
        df = load_api_spark(spark, args.api_url)

    else:
        raise SystemExit(f"Unknown source: {args.source}")

    # Minute aggregation
    agg = compute_minute_aggs_spark(df)
    print("\n=== Aggregation complete ===")
    print(f"Minutes generated: {agg.count()}")

    avg_scores = (
        agg.groupBy("patient_id")
           .agg(F.round(F.avg("score"), 1).alias("avg_score"))
           .orderBy("patient_id")
    )
    avg_scores.show()

    # (Parquet write skipped on Windows by design)
    # write_partitioned_parquet_spark(agg, args.out_dir)

    # Write aggregated data to BigQuery
    write_to_bigquery(
        agg_df=agg,
        project_id=args.bq_project,
        dataset=args.bq_dataset,
        table=args.bq_table,
        mode=args.bq_mode,
    )

    spark.stop()

def run_vitaldb_random_and_load_bq(
    case_count: int = 5,
    max_case_id: int = 6000,  # approximate upper bound of VitalDB case ids
) -> dict:
    """
    Helper for API / Cloud Function.

    - Picks `case_count` random VitalDB cases
    - Loads raw vitals via VitalDB
    - Aggregates per-minute + scores
    - Writes results to BigQuery
    - Returns a small JSON-friendly summary (case_ids + avg_scores)
    """

    # Read BigQuery config from env vars (same as your CLI defaults)
    bq_project = os.environ.get("BQ_PROJECT", "bigdata-vitals-analysis")
    bq_dataset = os.environ.get("BQ_DATASET", "vitals_dataset")
    bq_table   = os.environ.get("BQ_TABLE",   "vitals_agg")
    bq_mode    = os.environ.get("BQ_MODE",    "replace")  # or "append" if you prefer

    # Safety: cap case_count
    if case_count <= 0:
        case_count = 1
    if case_count > 20:
        case_count = 20

    # Pick random case ids
    case_ids = random.sample(range(1, max_case_id + 1), case_count)
    print(f"🎲 Random VitalDB cases chosen (API): {case_ids}")

    # Build Spark session (same config as main())
    spark = (
        SparkSession.builder
        .appName("health-stream-spark-vitaldb-api")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )

    # 1) Load VitalDB
    df = load_vitaldb_spark(spark, case_ids)

    # 2) Per-minute aggregation + scores
    agg = compute_minute_aggs_spark(df)
    print(f"=== Aggregation complete (API) ===")
    print(f"Minutes generated: {agg.count()}")

    # 3) Write to BigQuery
    write_to_bigquery(
        agg_df=agg,
        project_id=bq_project,
        dataset=bq_dataset,
        table=bq_table,
        mode=bq_mode,   # "replace" = truncate, "append" = keep history
    )

    # 4) Compute avg_score per patient (just like your CLI output)
    avg_scores_df = (
        agg.groupBy("patient_id")
           .agg(F.round(F.avg("score"), 1).alias("avg_score"))
           .orderBy("patient_id")
    )

    avg_pd = avg_scores_df.toPandas()

    # Stop Spark (important in Cloud Function / Cloud Run)
    spark.stop()

    # Return JSON-friendly structure
    return {
        "case_ids": case_ids,
        "patients": avg_pd.to_dict(orient="records"),
        # example of one entry: {"patient_id": "p_1137", "avg_score": 4.7}
    }

if __name__ == "__main__":
    main()
