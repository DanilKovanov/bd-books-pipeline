from pyspark.sql import SparkSession

def make_spark(app_name: str = "books-pipeline") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.master", "spark://spark-master:7077")

        # Hive metastore + warehouse
        .config("hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.warehouse.dir", "/warehouse")
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.sql.hive.convertMetastoreParquet", "false")
        .config("spark.sql.hive.convertMetastoreOrc", "false")
        .config("spark.sql.legacy.createHiveTableByDefault", "false")

        # --- Stability for shuffles ---
        .config("spark.local.dir", "/tmp/spark")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")

        # network / shuffle retries
        .config("spark.network.timeout", "600s")
        .config("spark.shuffle.io.maxRetries", "10")
        .config("spark.shuffle.io.retryWait", "10s")
        .config("spark.sql.broadcastTimeout", "600")

        .enableHiveSupport()
        .getOrCreate()
    )