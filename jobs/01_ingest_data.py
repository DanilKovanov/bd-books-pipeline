import os
import argparse
import datetime as dt
import shutil
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
# from jobs.spark_session import make_spark

DB = os.environ.get("HIVE_DB", "books")
INBOX = os.environ.get("INBOX_DIR", "/workspace/data/inbox")
DONE_DIR = os.environ.get("DONE_DIR", "/workspace/data/done")
WAREHOUSE_DIR = os.environ.get("SPARK_WAREHOUSE_DIR", "/warehouse")


def read_csv(spark, path: str):
    return (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .csv(path)
    )


def metric_row(stage, run_id, metric, value, details=""):
    return (stage, run_id, metric, float(value), details, dt.datetime.utcnow())


def write_metrics(spark, rows):
    df = spark.createDataFrame(rows, "stage string, run_id string, metric string, value double, details string, ts timestamp")
    df.write.mode("append").insertInto(f"{DB}.pipeline_metrics")


def safe_cast(df, col_name: str, cast_type: str):
    """Кастует колонку только если она существует."""
    if col_name in df.columns:
        return df.withColumn(col_name, F.col(col_name).cast(cast_type))
    return df


def safe_rename(df, old: str, new: str):
    """Переименовывает колонку только если она существует."""
    if old in df.columns and new not in df.columns:
        return df.withColumnRenamed(old, new)
    return df


def main(run_id: str):
    spark = (
        SparkSession.builder.appName("init_tables_books")
        .enableHiveSupport()
        .config("spark.sql.warehouse.dir", WAREHOUSE_DIR)
        .getOrCreate()
    )

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")


    t0 = dt.datetime.utcnow()
    inbox_path = Path(INBOX)
    csv_files = list(inbox_path.glob("*.csv"))
    if not csv_files:
        print(f"No CSV files found in {INBOX}")
        spark.stop()
        return
    csv_file = csv_files[0]
    ratings = read_csv(spark, str(csv_file))

    now = dt.datetime.utcnow()

    ratings = (
        safe_rename(ratings, "review/score", "review_score")
    )
    ratings = safe_rename(ratings, "review/time", "review_time")
    ratings = safe_rename(ratings, "review/summary", "review_summary")
    ratings = safe_rename(ratings, "review/text", "review_text")
    ratings = safe_rename(ratings, "review/helpfulness", "review_helpfulness")

    ratings = (
        ratings.withColumn("run_id", F.lit(run_id))
        .withColumn("ingested_at", F.lit(now))
    )

    ratings = safe_cast(ratings, "review_score", "double")
    ratings = safe_cast(ratings, "review_time", "bigint")
    ratings = safe_cast(ratings, "Price", "double")

    # Чтобы не “ходило кругами”: кэш + count ДО записи
    ratings = ratings.cache()

    ratings_rows = ratings.count()
    try:
        spark.table(f"{DB}.ratings_raw").limit(1).count()
    except:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {DB}.ratings_raw (
                Id STRING,
                Title STRING,
                Price DOUBLE,
                User_id STRING,
                profileName STRING,
                review_helpfulness STRING,
                review_score DOUBLE,
                review_time BIGINT,
                review_summary STRING,
                review_text STRING,
                run_id STRING,
                ingested_at TIMESTAMP
            )
            STORED AS PARQUET
            """
        )
    try:
        spark.table(f"{DB}.pipeline_metrics").limit(1).count()
    except:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {DB}.pipeline_metrics (
                stage STRING,
                run_id STRING,
                metric STRING,
                value DOUBLE,
                details STRING,
                ts TIMESTAMP
            )
            STORED AS PARQUET
            """
        )
    # Запись в Hive
    ratings.write.mode("append").insertInto(f"{DB}.ratings_raw")

    t1 = dt.datetime.utcnow()
    sec = (t1 - t0).total_seconds()
    dst_file = Path(DONE_DIR) / csv_file.name
    shutil.move(str(csv_file), str(dst_file))
    m = [
        metric_row("ingest", run_id, "ratings_rows", ratings_rows),
        metric_row("ingest", run_id, "duration_sec", sec),
    ]
    write_metrics(spark, m)

    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=os.environ.get("RUN_ID"))
    args = ap.parse_args()

    run_id = args.run_id or ("run_" + dt.datetime.utcnow().strftime("%Y%m%d_%H%M%S"))
    main(run_id)
