"""
Raw file downloader using httpx only.
No text extraction. No scraping. No browser rendering.
Content fingerprinting happens BEFORE saving or uploading.
"""

import hashlib
import json
import logging
import os
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

import httpx
import yaml
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

REPO_ROOT   = Path(__file__).parent.parent
CONFIG_DIR  = REPO_ROOT / "config"
RAW_DIR     = REPO_ROOT / "data" / "raw"

CONTENT_MAP = {
    "text/html":    ("html", "html"),
    "application/pdf": ("pdf", "pdf"),
    "application/json": ("json", "json"),
    "text/csv":     ("csv", "csv"),
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ("xlsx", "xlsx"),
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ("docx", "docx"),
    "application/octet-stream": (None, None),  # infer from URL
}

EXT_MAP = {
    ".html": ("html", "html"),
    ".htm":  ("html", "html"),
    ".pdf":  ("pdf",  "pdf"),
    ".json": ("json", "json"),
    ".csv":  ("csv",  "csv"),
    ".xlsx": ("xlsx", "xlsx"),
    ".docx": ("docx", "docx"),
}

JS_MARKERS = [
    b"<noscript>", b"enable javascript", b"javascript is required",
    b"window.location", b"document.cookie", b"cloudflare",
    b"challenge-running", b"just a moment",
]

_settings = None
_storage_cfg = None
_domain_delays = None


def _load_settings() -> dict:
    global _settings
    if _settings is None:
        with open(CONFIG_DIR / "settings.yaml") as f:
            _settings = yaml.safe_load(f)
    return _settings


def _load_storage_config() -> dict:
    global _storage_cfg
    if _storage_cfg is None:
        with open(CONFIG_DIR / "storage.yaml") as f:
            _storage_cfg = yaml.safe_load(f)
    return _storage_cfg


def _load_domain_delays() -> dict:
    global _domain_delays
    if _domain_delays is None:
        with open(CONFIG_DIR / "domain_delays.json") as f:
            _domain_delays = json.load(f)
    return _domain_delays


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _get_domain_delay(url: str) -> float:
    delays = _load_domain_delays()
    default = delays.get("default", 2.0)
    try:
        domain = urllib.parse.urlparse(url).netloc.replace("www.", "").lower()
        return delays.get(domain, default)
    except Exception:
        return default


def detect_content_type(url: str, headers: dict) -> str:
    ct = headers.get("content-type", headers.get("Content-Type", ""))
    if ct:
        ct = ct.split(";")[0].strip().lower()
        if ct in CONTENT_MAP:
            return ct

    # Fall back to URL extension
    try:
        path = urllib.parse.urlparse(url).path.lower()
        ext = Path(path).suffix
        if ext in EXT_MAP:
            for full_ct, (_, _) in CONTENT_MAP.items():
                if EXT_MAP.get(ext, (None,))[0] == CONTENT_MAP.get(full_ct, (None,))[0]:
                    return full_ct
            # simpler fallback
            folder, _ = EXT_MAP.get(ext, (None, None))
            if folder == "html":
                return "text/html"
            if folder == "pdf":
                return "application/pdf"
            if folder == "json":
                return "application/json"
            if folder == "csv":
                return "text/csv"
            if folder == "xlsx":
                return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            if folder == "docx":
                return "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    except Exception:
        pass

    return "unknown"


def get_target_folder(content_type: str) -> Path:
    entry = CONTENT_MAP.get(content_type)
    if entry and entry[0]:
        return RAW_DIR / entry[0]

    # Try extension inference for octet-stream case
    return None


def compute_content_fingerprint(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def generate_doc_id(tracker) -> str:
    n = tracker.get_next_doc_number()
    return f"DOC_{n:03d}"


def generate_filename(doc_id: str, company: str, url: str, ext: str) -> str:
    import re
    company_slug = re.sub(r"[^a-z0-9_]", "", company.lower().replace(" ", "_"))[:20]
    try:
        domain = urllib.parse.urlparse(url).netloc.replace("www.", "").lower()
        domain_slug = re.sub(r"[^a-z0-9_]", "_", domain)[:20]
    except Exception:
        domain_slug = "unknown"
    hash8 = hashlib.md5(url.encode()).hexdigest()[:8]
    clean_ext = ext.lstrip(".")
    return f"{doc_id}_{company_slug}_{domain_slug}_{hash8}.{clean_ext}"


def _is_js_required(content: bytes) -> bool:
    sample = content[:4096].lower()
    return any(marker in sample for marker in JS_MARKERS)


def download_direct(url: str):
    settings = _load_settings()
    user_agent = settings.get("user_agent", "GeorgiaEV-KB-Builder/1.0 Research Project")
    headers = {"User-Agent": user_agent}

    start = time.monotonic()
    try:
        with httpx.Client(follow_redirects=True, timeout=30.0, headers=headers) as client:
            response = client.get(url)

        elapsed_ms = int((time.monotonic() - start) * 1000)
        final_url  = str(response.url)
        was_redirected = final_url.rstrip("/") != url.rstrip("/")
        resp_headers = dict(response.headers)
        http_status  = response.status_code

        return response.content, resp_headers, final_url, http_status, elapsed_ms

    except httpx.TooManyRedirects:
        elapsed_ms = int((time.monotonic() - start) * 1000)
        return b"", {}, url, 0, elapsed_ms

    except httpx.TimeoutException:
        elapsed_ms = int((time.monotonic() - start) * 1000)
        return None, {}, url, -1, elapsed_ms

    except httpx.ConnectError:
        elapsed_ms = int((time.monotonic() - start) * 1000)
        return None, {}, url, -2, elapsed_ms

    except Exception as e:
        elapsed_ms = int((time.monotonic() - start) * 1000)
        logger.warning("download_direct unexpected error for %s: %s", url, e)
        return None, {}, url, -3, elapsed_ms


def download_url(url: str, company_name: str, doc_id: str, tracker, storage_client=None) -> dict:
    """
    Download a URL, fingerprint content, save locally, upload to B2.
    Returns a result dict matching the Download_Log columns spec.
    """
    from src import storage as stor

    settings   = _load_settings()
    stor_cfg   = _load_storage_config()
    max_size_mb = settings.get("max_file_size_mb", 50)
    upload_enabled = stor_cfg.get("upload_after_download", True)
    retention  = stor_cfg.get("local_retention_policy", "keep")

    result = {
        "doc_id":               doc_id,
        "url":                  url,
        "company_name":         company_name,
        "file_type":            None,
        "file_path":            None,
        "file_size_mb":         None,
        "downloaded":           "No",
        "download_status":      None,
        "content_type":         None,
        "content_fingerprint":  None,
        "content_last_modified": None,
        "etag":                 None,
        "final_url":            url,
        "was_redirected":       False,
        "http_status":          None,
        "source_backend":       "httpx",
        "response_time_ms":     None,
        "notes":                None,
        "storage_backend":      None,
        "bucket_name":          None,
        "object_key":           None,
        "cloud_uri":            None,
        "upload_status":        "Not Enabled",
        "uploaded_at":          None,
        "upload_etag":          None,
        "upload_version_id":    None,
        "upload_size_mb":       None,
        "local_retention_policy": retention,
        "is_duplicate":         False,
        "duplicate_of_url":     None,
    }

    # 1. Download
    content, resp_headers, final_url, http_status, response_time_ms = download_direct(url)

    result["final_url"]       = final_url
    result["was_redirected"]  = final_url.rstrip("/") != url.rstrip("/")
    result["http_status"]     = http_status
    result["response_time_ms"] = response_time_ms
    result["content_last_modified"] = resp_headers.get("last-modified") or resp_headers.get("Last-Modified")
    result["etag"]            = resp_headers.get("etag") or resp_headers.get("ETag")

    # Map http_status to status strings
    if content is None:
        if http_status == -1:
            result["download_status"] = "Failed - Timeout"
        elif http_status in (-2, -3):
            result["download_status"] = "Failed - Connection Error"
        else:
            result["download_status"] = "Failed - Connection Error"
        return result

    if len(content) == 0 and http_status == 0:
        result["download_status"] = "Failed - Redirect Loop"
        return result

    if http_status == 403:
        result["download_status"] = "Failed - Blocked (403)"
        return result

    if http_status == 404:
        result["download_status"] = "Failed - Not Found (404)"
        return result

    if http_status >= 400:
        result["download_status"] = f"Failed - Connection Error"
        result["notes"] = f"HTTP {http_status}"
        return result

    # 2. Content type
    content_type = detect_content_type(url, resp_headers)
    result["content_type"] = content_type

    # Detect JS-only pages
    if content_type == "text/html" and _is_js_required(content):
        result["download_status"] = "Failed - JS Required"
        return result

    # 3. Size check
    size_bytes = len(content)
    size_mb    = size_bytes / (1024 * 1024)

    if size_bytes == 0:
        result["download_status"] = "Failed - Empty File"
        return result

    if size_mb > max_size_mb:
        result["download_status"] = "Failed - Too Large"
        result["notes"] = f"{size_mb:.1f} MB exceeds limit of {max_size_mb} MB"
        return result

    # 4. Fingerprint BEFORE saving or uploading
    fingerprint = compute_content_fingerprint(content)
    result["content_fingerprint"] = fingerprint

    dup = tracker.fingerprint_exists(fingerprint)
    if dup:
        result["download_status"] = "Duplicate Content"
        result["is_duplicate"]    = True
        result["duplicate_of_url"] = dup if isinstance(dup, str) else None
        return result

    # 5. Determine target folder and extension
    folder = get_target_folder(content_type)
    ext    = None

    if folder is None:
        # Try URL extension
        try:
            url_path = urllib.parse.urlparse(url).path
            url_ext  = Path(url_path).suffix.lower()
            entry    = EXT_MAP.get(url_ext)
            if entry:
                folder = RAW_DIR / entry[0]
                ext    = url_ext.lstrip(".")
        except Exception:
            pass

    if folder is None:
        result["download_status"] = "Failed - Unknown Type"
        result["notes"] = f"Unrecognised content type: {content_type}"
        return result

    if ext is None:
        folder_name = folder.name
        ext = folder_name if folder_name in ("html", "pdf", "json", "csv", "xlsx", "docx") else "bin"

    result["file_type"] = ext
    folder.mkdir(parents=True, exist_ok=True)

    # 6. Build filename and save
    filename  = generate_filename(doc_id, company_name, url, ext)
    file_path = folder / filename

    if file_path.exists():
        result["download_status"] = "Already Exists"
        result["file_path"]       = str(file_path)
        result["file_size_mb"]    = round(file_path.stat().st_size / (1024 * 1024), 6)
        result["downloaded"]      = "Yes"
        return result

    file_path.write_bytes(content)
    result["file_path"]    = str(file_path)
    result["file_size_mb"] = round(size_mb, 6)

    # Register fingerprint
    tracker.record_fingerprint(fingerprint, url, str(file_path))

    # 7. Upload to Backblaze B2
    if upload_enabled:
        object_key = stor.build_object_key(doc_id, company_name, url, ext)
        upload_result = stor.upload_file(file_path, object_key, metadata={
            "company": company_name,
            "doc_id":  doc_id,
            "source_url": url[:500],
        })

        result["storage_backend"]   = upload_result.get("storage_backend")
        result["bucket_name"]       = upload_result.get("bucket_name")
        result["object_key"]        = upload_result.get("object_key")
        result["cloud_uri"]         = upload_result.get("cloud_uri")
        result["upload_status"]     = upload_result.get("upload_status", "Upload Failed")
        result["uploaded_at"]       = upload_result.get("uploaded_at")
        result["upload_etag"]       = upload_result.get("upload_etag")
        result["upload_version_id"] = upload_result.get("upload_version_id")
        result["upload_size_mb"]    = upload_result.get("upload_size_mb")

        # 8. Verify upload
        if upload_result.get("upload_status") == "Uploaded":
            if stor.verify_uploaded_object(object_key, size_bytes):
                result["upload_status"] = "Upload Verified"
            else:
                result["upload_status"] = "Upload Failed"
                result["notes"] = "Upload verification failed (size mismatch)"

        # 9. Delete local if retention policy says so and upload verified
        if retention == "delete_after_upload" and result["upload_status"] == "Upload Verified":
            try:
                file_path.unlink()
                tracker.mark_local_deleted(url)
                result["file_path"]  = None
                result["downloaded"] = "Yes"  # cloud copy exists
            except Exception as e:
                logger.warning("Failed to delete local file after upload: %s", e)
    else:
        result["upload_status"] = "Not Enabled"

    # Determine Downloaded = Yes/No
    if retention == "keep":
        result["downloaded"] = "Yes" if (result["file_path"] and result["file_size_mb"] and result["file_size_mb"] > 0) else "No"
    else:
        result["downloaded"] = "Yes" if result["upload_status"] == "Upload Verified" else "No"

    result["download_status"] = "Downloaded"

    # Per-domain rate limit delay
    time.sleep(_get_domain_delay(url))

    return result


def retry_failed(tracker) -> dict:
    settings = _load_settings()
    max_retries = settings.get("max_retries", 3)
    retry_delay = settings.get("retry_delay_seconds", 10)

    retryable_urls = tracker.get_retryable_urls()
    total = len(retryable_urls)
    succeeded = 0
    still_failed = 0

    logger.info("Retrying %d failed downloads", total)

    for item in retryable_urls:
        url          = item["url"]
        doc_id       = item.get("doc_id") or generate_doc_id(tracker)
        company_name = item.get("company_name", "unknown")

        time.sleep(retry_delay)
        result = download_url(url, company_name, doc_id, tracker)

        if result["download_status"] == "Downloaded":
            succeeded += 1
        else:
            still_failed += 1

        tracker.mark_downloaded(
            url=url,
            doc_id=result["doc_id"],
            status=result["download_status"],
            file_path=result["file_path"],
            content_type=result["content_type"],
            fingerprint=result["content_fingerprint"],
            last_modified=result["content_last_modified"],
            etag=result["etag"],
            file_size_mb=result["file_size_mb"],
            final_url=result["final_url"],
            was_redirected=result["was_redirected"],
            http_status=result["http_status"],
            source_backend=result["source_backend"],
            response_time_ms=result["response_time_ms"],
            local_retention_policy=result["local_retention_policy"],
        )
        if result.get("object_key"):
            tracker.mark_uploaded(url, result)

    return {"total": total, "succeeded": succeeded, "still_failed": still_failed}
