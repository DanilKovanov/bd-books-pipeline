import os
import argparse
import datetime as dt
import shutil
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
from jobs.spark_session import make_spark

DB = os.environ.get("HIVE_DB", "books")

# сколько рекомендаций на пользователя
TOPK = int(os.environ.get("TOPK", "10"))

# ограничим шaфл — иначе дефолт 200 может тебя убивать на 1GB RAM
SHUFFLE_PARTS = int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "32"))

MODEL_PATH = os.environ.get("INBOX_DIR", "/workspace/model/")


def metric_row(stage, run_id, metric, value, details=""):
    return (stage, run_id, metric, float(value), details, dt.datetime.utcnow())


def write_metrics(spark, rows):
    df = spark.createDataFrame(
        rows,
        "stage string, run_id string, metric string, value double, details string, ts timestamp",
    )
    df.write.mode("append").insertInto(f"{DB}.pipeline_metrics")


def main(run_id: str):
    spark = make_spark(app_name=f"infer_{run_id}")
    spark.sql(f"USE {DB}")

    # важное: уменьшаем shuffle
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTS))
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    t0 = dt.datetime.utcnow()

    # 1) читаем сырые рейтинги
    # ожидаем, что ingest положил сюда:
    # {DB}.ratings_raw (и там есть User_id, Id (book id), review_score)
    ratings_raw = spark.table(f"{DB}.ratings_raw").where(F.col("run_id") == run_id)

    # приведение/очистка
    # ВНИМАНИЕ: подстрой названия колонок под твою схему!
    # Ниже — самый частый вариант для Books_rating.csv:
    # User_id, Id (book_id), review_score
    r = (
        ratings_raw
        .select(
            F.col("User_id").cast("string").alias("user_id"),
            F.col("Id").cast("string").alias("book_id"),
            F.col("Title").cast("string").alias("book_title"),
            F.col("review_score").cast("double").alias("rating"),
        )
        .where(F.col("user_id").isNotNull() & F.col("book_id").isNotNull() & F.col("rating").isNotNull())
        .where(F.col("rating") > 0)
        .dropDuplicates(["user_id", "book_id"])
    )

    ratings_clean = (
        ratings_raw
        .select(
            F.col("User_id").cast("string").alias("user_id"),
            F.col("Title").cast("string").alias("book_title"),
            F.col("review_score").cast("double").alias("rating"),
            F.lit(run_id).alias("run_id"),
            F.lit(dt.datetime.utcnow()).alias("processed_at")
        )
        .where(
            F.col("user_id").isNotNull() &
            F.col("book_title").isNotNull() &
            F.col("rating").isNotNull()
        )
    )

    try:
        spark.table(f"{DB}.ratings_clean").limit(1).count()
    except:
        # Если таблица не существует, создаем ее
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {DB}.ratings_clean (
                user_id STRING,
                book_title STRING,
                rating DOUBLE,
                run_id STRING,
                processed_at TIMESTAMP
            )
            STORED AS PARQUET
        """)
    ratings_clean.write.mode("append").insertInto(f"{DB}.ratings_clean")

    # ALS требует int для user/item — делаем стабильные индексы через dense_rank на distinct
    # (Да, это тоже shuffle, но он один и контролируемый, а не гигантский window по всему датасету)
    users = r.select("user_id").distinct().withColumn("user_idx", F.dense_rank().over(
        __import__("pyspark").sql.window.Window.orderBy("user_id")
    ) - 1)

    items = r.select("book_id", "book_title").distinct().withColumn("book_idx", F.dense_rank().over(
        __import__("pyspark").sql.window.Window.orderBy("book_id")
    ) - 1)

    # Создаем маппинг book_id -> book_title для восстановления названий
    book_title_mapping = items.select("book_id", "book_title").distinct().cache()


    data = (
        r.join(users, "user_id", "inner")
         .join(items.select("book_id", "book_idx"), "book_id", "inner")
         .select(
            F.col("user_idx").cast("int"),
            F.col("book_idx").cast("int"),
            F.col("rating").cast("float"),
            F.lit(run_id).alias("run_id"),
            F.lit(dt.datetime.utcnow()).alias("processed_at"),
         )
    )

    # чуть стабилизируем распределение
    data = data.repartition(SHUFFLE_PARTS, "user_idx")

    try:
        model = ALS.load(MODEL_PATH)
        print(f"Loaded existing model from {MODEL_PATH}")
    except Exception as e:
        print(f"No existing model found at {MODEL_PATH}: {e}")
        print("Training new model from scratch")
        model = None

    train, test = data.randomSplit([0.8, 0.2], seed=42)

    if model is None:
        model = ALS(
            userCol="user_idx",
            itemCol="book_idx",
            ratingCol="rating",
            rank=int(os.environ.get("ALS_RANK", "5")),
            maxIter=int(os.environ.get("ALS_MAXITER", "5")),
            regParam=float(os.environ.get("ALS_REG", "0.1")),
            coldStartStrategy="drop",
            nonnegative=True,
            alpha=1.0
        )
    model = model.fit(train)
    try:
        model.save(MODEL_PATH)
    except Exception as e:
        shutil.rmtree(MODEL_PATH)
        model.save(MODEL_PATH)
    # 4) точность (RMSE)
    pred = model.transform(test)
    evaluator = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
    rmse = evaluator.evaluate(pred) if pred.take(1) else float("nan")

    # 5) рекомендации без window-ранжирования:
    # recommendForAllUsers возвращает array<struct<book_idx, rating>> уже отсортированный.
    recs = model.recommendForAllUsers(TOPK)

    # explode с позицией = rank (0..TOPK-1), без window вообще
    # posexplode -> (pos, col)
    recs_flat = (
        recs
        .select(
            F.col("user_idx"),
            F.posexplode("recommendations").alias("rank", "rec")
        )
        .select(
            F.col("user_idx"),
            F.col("rank").cast("int").alias("rank"),
            F.col("rec.book_idx").cast("int").alias("book_idx"),
            F.col("rec.rating").cast("double").alias("score"),
        )
    )

    # вернём исходные user_id / book_id
    recs_out = (
        recs_flat
        .join(users.select("user_id", "user_idx"), "user_idx", "left")
        .join(items.select("book_id", "book_title", "book_idx"), "book_idx", "left")
        .select(
            "user_id",
            F.col("book_title").alias("book_title"),
            "rank",
            "score",
            F.lit(run_id).alias("run_id"),
            F.lit(dt.datetime.utcnow()).alias("processed_at"),
        )
        .repartition(SHUFFLE_PARTS, "user_id")
    )

    # 6) запись
    try:
        spark.table(f"{DB}.user_recs").limit(1).count()
    except:
        # Если таблица не существует, создаем ее
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {DB}.user_recs (
                user_id STRING,
                book_title STRING,
                rank INT,
                score DOUBLE,
                run_id STRING,
                processed_at TIMESTAMP
            )
            STORED AS PARQUET
        """)
    recs_out.write.mode("append").insertInto(f"{DB}.user_recs")

    t1 = dt.datetime.utcnow()
    sec = (t1 - t0).total_seconds()

    m = []
    m.append(metric_row("infer", run_id, "ratings_rows", r.count()))
    m.append(metric_row("infer", run_id, "users", users.count()))
    m.append(metric_row("infer", run_id, "items", items.count()))
    m.append(metric_row("infer", run_id, "rmse", rmse if rmse == rmse else -1.0, "rmse=-1 means empty test"))
    m.append(metric_row("infer", run_id, "duration_sec", sec))
    write_metrics(spark, m)

    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=os.environ.get("RUN_ID"))
    args = ap.parse_args()

    rid = args.run_id or ("run_" + dt.datetime.utcnow().strftime("%Y%m%d_%H%M%S"))
    main(rid)
