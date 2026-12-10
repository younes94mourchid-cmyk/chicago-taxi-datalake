"""Tiny object-store abstraction used by the (non-Spark) ingestion code.

Two implementations: S3 (SeaweedFS / MinIO / AWS) for the real stack, and the
local filesystem for tests. Both expose the same handful of methods.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Protocol

from taxi_pipeline.common.config import StorageConfig


class ObjectStore(Protocol):
    def ensure_bucket(self, bucket: str) -> None: ...
    def put_bytes(self, bucket: str, key: str, data: bytes) -> None: ...
    def get_bytes(self, bucket: str, key: str) -> bytes: ...
    def exists(self, bucket: str, key: str) -> bool: ...
    def delete_prefix(self, bucket: str, prefix: str) -> int: ...
    def list_keys(self, bucket: str, prefix: str) -> list[str]: ...


class S3ObjectStore:
    def __init__(self, cfg: StorageConfig):
        import boto3
        from botocore.config import Config

        self._client = boto3.client(
            "s3",
            endpoint_url=cfg.endpoint_url,
            aws_access_key_id=cfg.access_key,
            aws_secret_access_key=cfg.secret_key,
            region_name=cfg.region,
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5, "mode": "standard"}),
        )

    def ensure_bucket(self, bucket: str) -> None:
        from botocore.exceptions import ClientError

        try:
            self._client.head_bucket(Bucket=bucket)
        except ClientError:
            self._client.create_bucket(Bucket=bucket)

    def put_bytes(self, bucket: str, key: str, data: bytes) -> None:
        self._client.put_object(Bucket=bucket, Key=key, Body=data)

    def get_bytes(self, bucket: str, key: str) -> bytes:
        return self._client.get_object(Bucket=bucket, Key=key)["Body"].read()

    def exists(self, bucket: str, key: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self._client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError:
            return False

    def list_keys(self, bucket: str, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return keys

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        keys = self.list_keys(bucket, prefix)
        for i in range(0, len(keys), 1000):
            batch = [{"Key": k} for k in keys[i : i + 1000]]
            self._client.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
        return len(keys)


class LocalObjectStore:
    def __init__(self, root: str):
        self._root = Path(root)

    def _path(self, bucket: str, key: str = "") -> Path:
        return self._root / bucket / key

    def ensure_bucket(self, bucket: str) -> None:
        self._path(bucket).mkdir(parents=True, exist_ok=True)

    def put_bytes(self, bucket: str, key: str, data: bytes) -> None:
        path = self._path(bucket, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def get_bytes(self, bucket: str, key: str) -> bytes:
        return self._path(bucket, key).read_bytes()

    def exists(self, bucket: str, key: str) -> bool:
        return self._path(bucket, key).is_file()

    def list_keys(self, bucket: str, prefix: str) -> list[str]:
        base = self._path(bucket)
        if not base.exists():
            return []
        return sorted(
            str(p.relative_to(base)) for p in base.rglob("*") if p.is_file() and str(p.relative_to(base)).startswith(prefix)
        )

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        keys = self.list_keys(bucket, prefix)
        target = self._path(bucket, prefix)
        if target.is_dir():
            shutil.rmtree(target)
        else:
            for key in keys:
                self._path(bucket, key).unlink(missing_ok=True)
        return len(keys)


def get_object_store(cfg: StorageConfig | None = None) -> ObjectStore:
    cfg = cfg or StorageConfig()
    if cfg.local_root:
        return LocalObjectStore(cfg.local_root)
    return S3ObjectStore(cfg)


def put_json(store: ObjectStore, bucket: str, key: str, payload: dict) -> None:
    store.put_bytes(bucket, key, json.dumps(payload, indent=2, default=str).encode("utf-8"))
