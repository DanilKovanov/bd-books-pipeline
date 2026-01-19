import os
from pyspark.sql import SparkSession

DB = os.environ.get("HIVE_DB", "books")
WAREHOUSE_DIR = os.environ.get("SPARK_WAREHOUSE_DIR", "/warehouse")


def main():
    spark = (
        SparkSession.builder.appName("init_tables_books")
        .enableHiveSupport()
        .config("spark.sql.warehouse.dir", WAREHOUSE_DIR)
        .getOrCreate()
    )

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

    # RAW: books_data.csv
    # spark.sql(
    #     f"""
    #     CREATE TABLE IF NOT EXISTS {DB}.books_raw (
    #         Title STRING,
    #         description STRING,
    #         authors STRING,
    #         image STRING,
    #         previewLink STRING,
    #         publisher STRING,
    #         publishedDate STRING,
    #         infoLink STRING,
    #         categories STRING,
    #         ratingsCount BIGINT,
    #         run_id STRING,
    #         ingested_at TIMESTAMP
    #     )
    #     STORED AS PARQUET
    #     """
    # )

    # RAW: Books_rating.csv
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

    # CLEAN fact table (for ALS)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DB}.ratings_clean (
            user_id STRING,
            book_title STRING,
            rating DOUBLE,
            run_id STRING,
            processed_at TIMESTAMP
        )
        STORED AS PARQUET
        """
    )

    # Recommendations (exportable)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DB}.user_recs (
            user_id STRING,
            book_title STRING,
            rank INT,
            score DOUBLE,
            run_id STRING,
            processed_at TIMESTAMP
        )
        STORED AS PARQUET
        """
    )

    # spark.sql(
    #     f"""
    #     CREATE TABLE IF NOT EXISTS {DB}.item_recs (
    #         book_title STRING,
    #         rec_user_id STRING,
    #         rank INT,
    #         score DOUBLE,
    #         run_id STRING,
    #         processed_at TIMESTAMP
    #     )
    #     STORED AS PARQUET
    #     """
    # )

    # Pipeline metrics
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

    spark.stop()


if __name__ == "__main__":
    main()