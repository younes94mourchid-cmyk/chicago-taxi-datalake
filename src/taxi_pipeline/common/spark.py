"""SparkSession factory shared by every Spark job."""
from __future__ import annotations

from pyspark.sql import SparkSession

from taxi_pipeline.common.config import SparkConfig, StorageConfig


def build_spark(app_name: str, storage: StorageConfig | None = None, spark_cfg: SparkConfig | None = None) -> SparkSession:
    storage = storage or StorageConfig()
    spark_cfg = spark_cfg or SparkConfig()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(spark_cfg.master)
        .config("spark.driver.memory", spark_cfg.driver_memory)
        .config("spark.sql.shuffle.partitions", str(spark_cfg.shuffle_partitions))
        # Source timestamps are Chicago local "floating" timestamps: keep them as-is.
        .config("spark.sql.session.timeZone", "UTC")
        # Re-running a period only overwrites the partitions it touches (idempotence).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if not storage.local_root:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", storage.endpoint_url)
            .config("spark.hadoop.fs.s3a.access.key", storage.access_key)
            .config("spark.hadoop.fs.s3a.secret.key", storage.secret_key)
            .config("spark.hadoop.fs.s3a.endpoint.region", storage.region)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(storage.endpoint_url.startswith("https")).lower())
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.fast.upload", "true")
            # Avoid _SUCCESS-less partial reads and make commits cheaper on object storage.
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
