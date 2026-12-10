"""Central configuration, read from environment variables.

Every setting has a sensible default for the docker-compose stack so that the
code runs unchanged inside the containers, and can be overridden for tests or
another deployment target.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class StorageConfig:
    # When ``local_root`` is set, the datalake lives on the local filesystem
    # (used by unit tests and quick local runs). Otherwise it lives in S3.
    local_root: str | None = field(default_factory=lambda: _env("LAKE_LOCAL_ROOT"))
    endpoint_url: str = field(default_factory=lambda: _env("S3_ENDPOINT_URL", "http://seaweedfs:8333"))
    access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "datalake"))
    secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "datalake-secret"))
    region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    bronze_bucket: str = field(default_factory=lambda: _env("LAKE_BRONZE_BUCKET", "bronze"))
    silver_bucket: str = field(default_factory=lambda: _env("LAKE_SILVER_BUCKET", "silver"))
    gold_bucket: str = field(default_factory=lambda: _env("LAKE_GOLD_BUCKET", "gold"))

    @property
    def buckets(self) -> list[str]:
        return [self.bronze_bucket, self.silver_bucket, self.gold_bucket]

    def uri(self, bucket: str, *parts: str) -> str:
        """URI understood by Spark for ``bucket/parts``."""
        suffix = "/".join(p.strip("/") for p in parts if p)
        if self.local_root:
            base = f"file://{os.path.abspath(self.local_root)}/{bucket}"
        else:
            base = f"s3a://{bucket}"
        return f"{base}/{suffix}" if suffix else base


@dataclass(frozen=True)
class SodaConfig:
    base_url: str = field(default_factory=lambda: _env("SODA_BASE_URL", "https://data.cityofchicago.org"))
    dataset_id: str = field(default_factory=lambda: _env("SODA_DATASET_ID", "wrvz-psew"))
    app_token: str | None = field(default_factory=lambda: _env("SODA_APP_TOKEN"))
    page_size: int = field(default_factory=lambda: int(_env("SODA_PAGE_SIZE", "50000")))
    timeout_s: int = field(default_factory=lambda: int(_env("SODA_TIMEOUT_S", "300")))
    max_retries: int = field(default_factory=lambda: int(_env("SODA_MAX_RETRIES", "5")))


@dataclass(frozen=True)
class SparkConfig:
    master: str = field(default_factory=lambda: _env("SPARK_MASTER", "local[*]"))
    driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "2g"))
    shuffle_partitions: int = field(default_factory=lambda: int(_env("SPARK_SHUFFLE_PARTITIONS", "16")))


@dataclass(frozen=True)
class WarehouseConfig:
    jdbc_url: str = field(
        default_factory=lambda: _env("WAREHOUSE_JDBC_URL", "jdbc:postgresql://postgres:5432/warehouse")
    )
    user: str = field(default_factory=lambda: _env("WAREHOUSE_USER", "warehouse"))
    password: str = field(default_factory=lambda: _env("WAREHOUSE_PASSWORD", "warehouse"))
    schema: str = field(default_factory=lambda: _env("WAREHOUSE_SCHEMA", "gold"))


@dataclass(frozen=True)
class QualityConfig:
    # Minimal share of bronze rows that must survive silver validation.
    min_valid_ratio: float = field(default_factory=lambda: float(_env("DQ_MIN_VALID_RATIO", "0.90")))


# Dataset paths inside each bucket
TRIPS_DATASET = "chicago_taxi_trips"
COMMUNITY_AREAS_DATASET = "reference/community_areas"
REJECTED_DATASET = "chicago_taxi_trips_rejected"
QUALITY_REPORTS = "_quality_reports"
