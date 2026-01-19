import os
import argparse
import datetime as dt
from pyspark.sql import functions as F
from jobs.spark_session import make_spark

DB = os.environ.get("HIVE_DB", "books")
WAREHOUSE_REPORTS = os.environ.get("WAREHOUSE_REPORTS", "/warehouse/reports")


def metric_row(stage, run_id, metric, value, details=""):
    return (stage, run_id, metric, float(value), details, dt.datetime.utcnow())


def write_metrics(spark, rows):
    df = spark.createDataFrame(
        rows,
        "stage string, run_id string, metric string, value double, details string, ts timestamp",
    )
    df.write.mode("append").insertInto(f"{DB}.pipeline_metrics")


def write_one_csv(df, path):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)


def step_A(spark, run_id, out_root):
    ratings = spark.table(f"{DB}.ratings_clean").where(F.col("run_id") == run_id)

    # ВАЖНО: всё приводим к float, чтобы schema value double не ломалась
    users_n = float(ratings.select("user_id").distinct().count())
    books_n = float(ratings.select("book_title").distinct().count())
    ratings_n = float(ratings.count())
    avg_rating = float(ratings.agg(F.avg("rating")).first()[0] or 0.0)

    summary = spark.createDataFrame(
        [
            ("users", users_n),
            ("books", books_n),
            ("ratings", ratings_n),
            ("avg_rating", avg_rating),
        ],
        "metric string, value double",
    )
    write_one_csv(summary, f"{out_root}/A/dataset_summary_csv")

    dist = (
        ratings.groupBy(F.round("rating", 1).alias("rating"))
        .agg(F.count("*").alias("count"))
        .orderBy("rating")
    )
    write_one_csv(dist, f"{out_root}/A/ratings_distribution_csv")

    return [
        metric_row("A_reporting", run_id, "users", users_n),
        metric_row("A_reporting", run_id, "books", books_n),
        metric_row("A_reporting", run_id, "ratings", ratings_n),
        metric_row("A_reporting", run_id, "avg_rating", avg_rating),
    ]


def step_B(spark, run_id, out_root):
    ratings = spark.table(f"{DB}.ratings_clean").where(F.col("run_id") == run_id)

    top_books = (
        ratings.groupBy("book_title")
        .agg(F.count("*").alias("n"), F.avg("rating").alias("avg_rating"))
        .orderBy(F.col("n").desc())
        .limit(50)
    )
    write_one_csv(top_books, f"{out_root}/B/top_books_csv")

    top_users = (
        ratings.groupBy("user_id")
        .agg(F.count("*").alias("n"), F.avg("rating").alias("avg_rating"))
        .orderBy(F.col("n").desc())
        .limit(50)
    )
    write_one_csv(top_users, f"{out_root}/B/top_users_csv")

    recs = spark.table(f"{DB}.user_recs").where(F.col("run_id") == run_id)
    sample_recs = (
        recs.orderBy("user_id", "rank")
        .groupBy("user_id")
        .agg(F.collect_list(F.struct("rank", "book_title", "score")).alias("recs"))
        .limit(50)
        .withColumn("recs_json", F.to_json("recs"))
        .select("user_id", "recs_json")
    )
    write_one_csv(sample_recs, f"{out_root}/B/sample_recommendations_csv")

    sample_recs.write \
        .mode("overwrite") \
        .option("quote", "\"") \
        .option("escape", "\"") \
        .option("header", True) \
        .csv(f"{out_root}/B/sample_recommendations_csv")
    
    return [metric_row("B_reporting", run_id, "top_books_rows", float(top_books.count()))]


def main(run_id: str):
    spark = make_spark(app_name=f"analytics_{run_id}")
    out_root = f"{WAREHOUSE_REPORTS}/{run_id}"

    t0 = dt.datetime.utcnow()
    metrics = []
    metrics += step_A(spark, run_id, out_root)
    metrics += step_B(spark, run_id, out_root)
    t1 = dt.datetime.utcnow()

    metrics.append(metric_row("analytics", run_id, "duration_sec", (t1 - t0).total_seconds()))
    write_metrics(spark, metrics)

    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=os.environ.get("RUN_ID"))
    args = ap.parse_args()
    if not args.run_id:
        args.run_id = "run_" + dt.datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    main(args.run_id)
