"""
Backblaze B2 object storage via boto3 S3-compatible API.
Credentials are loaded from environment variables only — never hardcoded.
All uploaded objects are private by default.
"""

import hashlib
import io
import logging
import os
import re
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

import boto3
import yaml
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

CONFIG_PATH = Path(__file__).parent.parent / "config" / "storage.yaml"

_storage_config = None
_s3_client = None


def load_storage_config() -> dict:
    global _storage_config
    if _storage_config is None:
        with open(CONFIG_PATH, "r") as f:
            _storage_config = yaml.safe_load(f)
    return _storage_config


def get_storage_client():
    global _s3_client
    if _s3_client is not None:
        return _s3_client

    cfg = load_storage_config()

    bucket_name  = os.getenv(cfg["bucket_name_env"])
    endpoint_url = os.getenv(cfg["endpoint_url_env"])
    region       = os.getenv(cfg["region_name_env"])
    access_key   = os.getenv(cfg["access_key_env"])
    secret_key   = os.getenv(cfg["secret_key_env"])

    if not all([bucket_name, endpoint_url, region, access_key, secret_key]):
        raise EnvironmentError(
            "B2 credentials incomplete. Set B2_BUCKET_NAME, B2_ENDPOINT_URL, "
            "B2_REGION, B2_ACCESS_KEY_ID, B2_SECRET_ACCESS_KEY in .env"
        )

    _s3_client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=region,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    logger.info("B2 client initialised (endpoint=%s)", endpoint_url)
    return _s3_client


def _get_bucket_name() -> str:
    cfg = load_storage_config()
    return os.getenv(cfg["bucket_name_env"])


def build_object_key(doc_id: str, company_name: str, url: str, ext: str) -> str:
    cfg = load_storage_config()
    prefix = cfg.get("cloud_prefix", "georgia_ev/raw")

    company_slug = re.sub(r"[^a-z0-9_]", "", company_name.lower().replace(" ", "_"))[:20]
    parsed = urllib.parse.urlparse(url)
    domain_raw = parsed.netloc.replace("www.", "")
    domain_slug = re.sub(r"[^a-z0-9_]", "_", domain_raw.lower())[:20]
    hash8 = hashlib.md5(url.encode()).hexdigest()[:8]

    clean_ext = ext.lstrip(".")
    return f"{prefix}/{clean_ext}/{doc_id}_{company_slug}_{domain_slug}_{hash8}.{clean_ext}"


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def upload_file(local_path, object_key: str, metadata: dict = None) -> dict:
    local_path = Path(local_path)
    client = get_storage_client()
    bucket = _get_bucket_name()
    extra = {}
    if metadata:
        extra["Metadata"] = {str(k): str(v) for k, v in metadata.items()}

    try:
        with open(local_path, "rb") as f:
            response = client.put_object(
                Bucket=bucket,
                Key=object_key,
                Body=f,
                **extra,
            )
        size_mb = local_path.stat().st_size / (1024 * 1024)
        cloud_uri = f"b2://{bucket}/{object_key}"
        logger.info("Uploaded %s -> %s (%.3f MB)", local_path.name, object_key, size_mb)
        return {
            "storage_backend":   "backblaze_b2",
            "bucket_name":       bucket,
            "object_key":        object_key,
            "cloud_uri":         cloud_uri,
            "upload_status":     "Uploaded",
            "uploaded_at":       _now_iso(),
            "upload_etag":       response.get("ETag", "").strip('"'),
            "upload_version_id": response.get("VersionId"),
            "upload_size_mb":    round(size_mb, 6),
            "notes":             None,
        }
    except ClientError as e:
        logger.error("Upload failed for %s: %s", object_key, e)
        return {
            "storage_backend":   "backblaze_b2",
            "bucket_name":       bucket,
            "object_key":        object_key,
            "cloud_uri":         None,
            "upload_status":     "Upload Failed",
            "uploaded_at":       None,
            "upload_etag":       None,
            "upload_version_id": None,
            "upload_size_mb":    None,
            "notes":             str(e),
        }


def upload_bytes(content: bytes, object_key: str, metadata: dict = None) -> dict:
    client = get_storage_client()
    bucket = _get_bucket_name()
    extra = {}
    if metadata:
        extra["Metadata"] = {str(k): str(v) for k, v in metadata.items()}

    try:
        response = client.put_object(
            Bucket=bucket,
            Key=object_key,
            Body=io.BytesIO(content),
            **extra,
        )
        size_mb = len(content) / (1024 * 1024)
        cloud_uri = f"b2://{bucket}/{object_key}"
        return {
            "storage_backend":   "backblaze_b2",
            "bucket_name":       bucket,
            "object_key":        object_key,
            "cloud_uri":         cloud_uri,
            "upload_status":     "Uploaded",
            "uploaded_at":       _now_iso(),
            "upload_etag":       response.get("ETag", "").strip('"'),
            "upload_version_id": response.get("VersionId"),
            "upload_size_mb":    round(size_mb, 6),
            "notes":             None,
        }
    except ClientError as e:
        logger.error("Upload (bytes) failed for %s: %s", object_key, e)
        return {
            "storage_backend":   "backblaze_b2",
            "bucket_name":       bucket,
            "object_key":        object_key,
            "cloud_uri":         None,
            "upload_status":     "Upload Failed",
            "uploaded_at":       None,
            "upload_etag":       None,
            "upload_version_id": None,
            "upload_size_mb":    None,
            "notes":             str(e),
        }


def object_exists(object_key: str) -> bool:
    try:
        client = get_storage_client()
        client.head_object(Bucket=_get_bucket_name(), Key=object_key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return False
        raise


def get_object_metadata(object_key: str) -> dict:
    client = get_storage_client()
    response = client.head_object(Bucket=_get_bucket_name(), Key=object_key)
    return {
        "size":          response.get("ContentLength", 0),
        "etag":          response.get("ETag", "").strip('"'),
        "last_modified": str(response.get("LastModified", "")),
        "content_type":  response.get("ContentType", ""),
        "metadata":      response.get("Metadata", {}),
    }


def download_object(object_key: str, target_path) -> Path:
    target_path = Path(target_path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    client = get_storage_client()
    client.download_file(_get_bucket_name(), object_key, str(target_path))
    logger.info("Downloaded %s -> %s", object_key, target_path)
    return target_path


def get_presigned_url(object_key: str, expires_seconds: int = 3600) -> str:
    client = get_storage_client()
    url = client.generate_presigned_url(
        "get_object",
        Params={"Bucket": _get_bucket_name(), "Key": object_key},
        ExpiresIn=expires_seconds,
    )
    return url


def verify_uploaded_object(object_key: str, expected_size_bytes: int) -> bool:
    try:
        meta = get_object_metadata(object_key)
        return meta["size"] == expected_size_bytes
    except Exception as e:
        logger.warning("Upload verification failed for %s: %s", object_key, e)
        return False
