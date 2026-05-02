"""
All metadata database operations.
Raw files are never stored here — only metadata and cloud object references.
PostgreSQL is primary; SQLite is local fallback.
"""

import hashlib
import json
import logging
import urllib.parse
from datetime import datetime, timedelta, timezone

import yaml
from sqlalchemy import text

from src.db import get_connection, get_database_backend, run_migrations

logger = logging.getLogger(__name__)

_settings = None
_SETTINGS_PATH = None


def _load_settings() -> dict:
    global _settings
    if _settings is None:
        from pathlib import Path
        path = Path(__file__).parent.parent / "config" / "settings.yaml"
        with open(path) as f:
            _settings = yaml.safe_load(f)
    return _settings


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def normalize_url(url: str) -> str:
    try:
        parsed = urllib.parse.urlparse(url.strip().lower())
        # Sort query params
        query = urllib.parse.urlencode(sorted(urllib.parse.parse_qsl(parsed.query)))
        normalized = urllib.parse.urlunparse((
            parsed.scheme,
            parsed.netloc,
            parsed.path.rstrip("/"),
            parsed.params,
            query,
            "",  # strip fragment
        ))
        return normalized
    except Exception:
        return url.strip().lower()


def init_db():
    run_migrations()


def add_url(
    url: str,
    query: str,
    company: str,
    search_title: str = None,
    search_snippet: str = None,
    search_score: float = None,
    search_backend: str = "tavily",
) -> bool:
    engine = get_connection()
    backend = get_database_backend()
    norm = normalize_url(url)
    parsed = urllib.parse.urlparse(url)
    domain = parsed.netloc.replace("www.", "")
    now = _now()

    with engine.begin() as conn:
        # Check if already known
        row = conn.execute(
            text("SELECT id FROM urls WHERE normalized_url = :norm"),
            {"norm": norm},
        ).fetchone()

        if row:
            conn.execute(
                text("UPDATE urls SET last_seen_at = :now WHERE normalized_url = :norm"),
                {"now": now, "norm": norm},
            )
            return False

        if backend == "postgres":
            stmt = text("""
                INSERT INTO urls (url, normalized_url, domain, first_discovered_at,
                    last_seen_at, discovered_by_query, discovered_for_company,
                    search_backend, search_title, search_snippet, search_score)
                VALUES (:url, :norm, :domain, :now, :now, :query, :company,
                    :backend, :title, :snippet, :score)
                ON CONFLICT DO NOTHING
            """)
        else:
            stmt = text("""
                INSERT OR IGNORE INTO urls (url, normalized_url, domain, first_discovered_at,
                    last_seen_at, discovered_by_query, discovered_for_company,
                    search_backend, search_title, search_snippet, search_score)
                VALUES (:url, :norm, :domain, :now, :now, :query, :company,
                    :backend, :title, :snippet, :score)
            """)

        conn.execute(stmt, {
            "url":     url,
            "norm":    norm,
            "domain":  domain,
            "now":     now,
            "query":   query,
            "company": company,
            "backend": search_backend,
            "title":   search_title,
            "snippet": search_snippet,
            "score":   search_score,
        })
    return True


def add_url_company_mapping(url: str, company: str, query: str):
    engine = get_connection()
    backend = get_database_backend()
    now = _now()

    with engine.begin() as conn:
        if backend == "postgres":
            stmt = text("""
                INSERT INTO url_company_map (url, company_name, discovered_by_query, discovered_at)
                VALUES (:url, :company, :query, :now)
                ON CONFLICT (url, company_name) DO NOTHING
            """)
        else:
            stmt = text("""
                INSERT OR IGNORE INTO url_company_map
                    (url, company_name, discovered_by_query, discovered_at)
                VALUES (:url, :company, :query, :now)
            """)
        conn.execute(stmt, {"url": url, "company": company, "query": query, "now": now})


def mark_downloaded(
    url: str,
    doc_id: str,
    status: str,
    file_path: str,
    content_type: str,
    fingerprint: str,
    last_modified: str,
    etag: str,
    file_size_mb: float,
    final_url: str,
    was_redirected: bool,
    http_status: int,
    source_backend: str,
    response_time_ms: int,
    local_retention_policy: str,
):
    engine = get_connection()
    norm = normalize_url(url)
    now = _now()
    local_file_exists = 1 if (file_path and status == "Downloaded") else 0

    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE urls SET
                doc_id                 = :doc_id,
                last_download_status   = :status,
                last_download_at       = :now,
                file_path              = :file_path,
                content_type_detected  = :content_type,
                content_fingerprint    = :fingerprint,
                content_last_modified  = :last_modified,
                etag                   = :etag,
                file_size_mb           = :file_size_mb,
                final_url              = :final_url,
                was_redirected         = :was_redirected,
                http_status            = :http_status,
                source_backend         = :source_backend,
                response_time_ms       = :response_time_ms,
                local_retention_policy = :retention,
                local_file_exists      = :local_exists,
                download_attempts      = download_attempts + 1
            WHERE normalized_url = :norm
        """), {
            "doc_id":          doc_id,
            "status":          status,
            "now":             now,
            "file_path":       file_path,
            "content_type":    content_type,
            "fingerprint":     fingerprint,
            "last_modified":   last_modified,
            "etag":            etag,
            "file_size_mb":    file_size_mb,
            "final_url":       final_url,
            "was_redirected":  1 if was_redirected else 0,
            "http_status":     http_status,
            "source_backend":  source_backend,
            "response_time_ms": response_time_ms,
            "retention":       local_retention_policy,
            "local_exists":    local_file_exists,
            "norm":            norm,
        })


def mark_uploaded(url: str, upload_result: dict):
    engine = get_connection()
    norm = normalize_url(url)

    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE urls SET
                storage_backend    = :backend,
                bucket_name        = :bucket,
                object_key         = :object_key,
                cloud_uri          = :cloud_uri,
                upload_status      = :upload_status,
                uploaded_at        = :uploaded_at,
                upload_etag        = :upload_etag,
                upload_version_id  = :upload_version_id,
                upload_size_mb     = :upload_size_mb
            WHERE normalized_url = :norm
        """), {
            "backend":          upload_result.get("storage_backend"),
            "bucket":           upload_result.get("bucket_name"),
            "object_key":       upload_result.get("object_key"),
            "cloud_uri":        upload_result.get("cloud_uri"),
            "upload_status":    upload_result.get("upload_status"),
            "uploaded_at":      upload_result.get("uploaded_at"),
            "upload_etag":      upload_result.get("upload_etag"),
            "upload_version_id": upload_result.get("upload_version_id"),
            "upload_size_mb":   upload_result.get("upload_size_mb"),
            "norm":             norm,
        })


def mark_local_deleted(url: str):
    engine = get_connection()
    norm = normalize_url(url)
    now = _now()
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE urls SET local_file_exists = 0, local_deleted_at = :now, file_path = NULL
            WHERE normalized_url = :norm
        """), {"now": now, "norm": norm})


def is_known(url: str) -> bool:
    engine = get_connection()
    norm = normalize_url(url)
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT id FROM urls WHERE normalized_url = :norm"),
            {"norm": norm},
        ).fetchone()
    return row is not None


def fingerprint_exists(fingerprint: str):
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT first_url FROM content_fingerprints WHERE fingerprint = :fp"),
            {"fp": fingerprint},
        ).fetchone()
    if row:
        return row[0]
    return False


def record_fingerprint(
    fingerprint: str,
    url: str,
    file_path: str = None,
    bucket_name: str = None,
    object_key: str = None,
    cloud_uri: str = None,
):
    engine = get_connection()
    backend = get_database_backend()
    now = _now()
    with engine.begin() as conn:
        if backend == "postgres":
            conn.execute(text("""
                INSERT INTO content_fingerprints
                    (fingerprint, first_url, first_file_path, first_bucket_name,
                     first_object_key, first_cloud_uri, first_seen_at, duplicate_count)
                VALUES (:fp, :url, :fp_path, :bucket, :obj_key, :cloud_uri, :now, 0)
                ON CONFLICT (fingerprint) DO UPDATE SET duplicate_count = content_fingerprints.duplicate_count + 1
            """), {
                "fp": fingerprint, "url": url, "fp_path": file_path,
                "bucket": bucket_name, "obj_key": object_key,
                "cloud_uri": cloud_uri, "now": now,
            })
        else:
            existing = conn.execute(
                text("SELECT fingerprint FROM content_fingerprints WHERE fingerprint = :fp"),
                {"fp": fingerprint},
            ).fetchone()
            if existing:
                conn.execute(
                    text("UPDATE content_fingerprints SET duplicate_count = duplicate_count + 1 WHERE fingerprint = :fp"),
                    {"fp": fingerprint},
                )
            else:
                conn.execute(text("""
                    INSERT INTO content_fingerprints
                        (fingerprint, first_url, first_file_path, first_bucket_name,
                         first_object_key, first_cloud_uri, first_seen_at, duplicate_count)
                    VALUES (:fp, :url, :fp_path, :bucket, :obj_key, :cloud_uri, :now, 0)
                """), {
                    "fp": fingerprint, "url": url, "fp_path": file_path,
                    "bucket": bucket_name, "obj_key": object_key,
                    "cloud_uri": cloud_uri, "now": now,
                })


def get_retryable_urls() -> list:
    engine = get_connection()
    retryable = ("Failed - Timeout", "Failed - Connection Error", "Failed - JS Required")
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT url, doc_id, discovered_for_company
            FROM urls
            WHERE last_download_status IN :statuses
              AND download_attempts < :max_retries
        """), {"statuses": retryable, "max_retries": _load_settings().get("max_retries", 3)}).fetchall()
    return [{"url": r[0], "doc_id": r[1], "company_name": r[2]} for r in rows]


def get_by_doc_id(doc_id: str) -> dict:
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT * FROM urls WHERE doc_id = :doc_id"),
            {"doc_id": doc_id},
        ).mappings().fetchone()
    return dict(row) if row else None


def get_by_object_key(object_key: str) -> dict:
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT * FROM urls WHERE object_key = :key"),
            {"key": object_key},
        ).mappings().fetchone()
    return dict(row) if row else None


def get_cloud_location(url: str) -> dict:
    engine = get_connection()
    norm = normalize_url(url)
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT storage_backend, bucket_name, object_key, cloud_uri, upload_status
            FROM urls WHERE normalized_url = :norm
        """), {"norm": norm}).mappings().fetchone()
    return dict(row) if row else {}


def compute_query_set_hash(query_list: list, temporal_config: dict) -> str:
    data = sorted(query_list) + [json.dumps(temporal_config, sort_keys=True)]
    return hashlib.sha256(json.dumps(data).encode()).hexdigest()


def update_query_convergence(
    company: str,
    query: str,
    query_family: int,
    temporal_variant: str,
    query_set_hash: str,
    new_url_count: int,
    run_id: str,
):
    engine = get_connection()
    backend = get_database_backend()
    settings = _load_settings()
    consecutive_needed = settings.get("query_convergence_consecutive_runs", 2)
    now = _now()

    with engine.begin() as conn:
        row = conn.execute(text("""
            SELECT id, consecutive_no_new, total_runs, is_converged
            FROM query_convergence
            WHERE company_name = :company AND query_text = :query
        """), {"company": company, "query": query}).fetchone()

        if row:
            qid, consec, total_runs, already_converged = row
            if already_converged:
                return
            new_consec = consec + 1 if new_url_count == 0 else 0
            is_converged = 1 if new_consec >= consecutive_needed else 0
            conn.execute(text("""
                UPDATE query_convergence SET
                    total_runs          = total_runs + 1,
                    last_run_id         = :run_id,
                    last_run_at         = :now,
                    new_urls_last_run   = :new_count,
                    urls_found_last_run = :new_count,
                    consecutive_no_new  = :consec,
                    is_converged        = :converged,
                    query_set_hash      = :hash
                WHERE id = :qid
            """), {
                "run_id": run_id, "now": now,
                "new_count": new_url_count, "consec": new_consec,
                "converged": is_converged, "hash": query_set_hash, "qid": qid,
            })
        else:
            new_consec = 1 if new_url_count == 0 else 0
            is_converged = 1 if new_consec >= consecutive_needed else 0
            if backend == "postgres":
                conn.execute(text("""
                    INSERT INTO query_convergence
                        (company_name, query_text, query_family, temporal_variant,
                         query_set_hash, total_runs, last_run_id, last_run_at,
                         urls_found_last_run, new_urls_last_run, consecutive_no_new, is_converged)
                    VALUES (:company, :query, :family, :variant, :hash, 1, :run_id, :now,
                            :new_count, :new_count, :consec, :converged)
                    ON CONFLICT DO NOTHING
                """), {
                    "company": company, "query": query, "family": query_family,
                    "variant": temporal_variant, "hash": query_set_hash,
                    "run_id": run_id, "now": now,
                    "new_count": new_url_count, "consec": new_consec,
                    "converged": is_converged,
                })
            else:
                conn.execute(text("""
                    INSERT OR IGNORE INTO query_convergence
                        (company_name, query_text, query_family, temporal_variant,
                         query_set_hash, total_runs, last_run_id, last_run_at,
                         urls_found_last_run, new_urls_last_run, consecutive_no_new, is_converged)
                    VALUES (:company, :query, :family, :variant, :hash, 1, :run_id, :now,
                            :new_count, :new_count, :consec, :converged)
                """), {
                    "company": company, "query": query, "family": query_family,
                    "variant": temporal_variant, "hash": query_set_hash,
                    "run_id": run_id, "now": now,
                    "new_count": new_url_count, "consec": new_consec,
                    "converged": is_converged,
                })

    _update_company_convergence(company, query_set_hash)


def _update_company_convergence(company: str, query_set_hash: str):
    engine = get_connection()
    backend = get_database_backend()
    now = _now()
    with engine.begin() as conn:
        row = conn.execute(text("""
            SELECT COUNT(*) as total,
                   SUM(CASE WHEN is_converged = 1 THEN 1 ELSE 0 END) as conv
            FROM query_convergence WHERE company_name = :company
        """), {"company": company}).fetchone()
        total, conv = row[0], row[1] or 0
        all_conv = 1 if (total > 0 and conv >= total) else 0

        if backend == "postgres":
            conn.execute(text("""
                INSERT INTO company_convergence
                    (company_name, total_queries, converged_queries, query_set_hash,
                     all_converged, last_updated)
                VALUES (:company, :total, :conv, :hash, :all_conv, :now)
                ON CONFLICT (company_name) DO UPDATE SET
                    total_queries    = EXCLUDED.total_queries,
                    converged_queries = EXCLUDED.converged_queries,
                    query_set_hash   = EXCLUDED.query_set_hash,
                    all_converged    = EXCLUDED.all_converged,
                    last_updated     = EXCLUDED.last_updated
            """), {
                "company": company, "total": total, "conv": conv,
                "hash": query_set_hash, "all_conv": all_conv, "now": now,
            })
        else:
            conn.execute(text("""
                INSERT OR REPLACE INTO company_convergence
                    (company_name, total_queries, converged_queries, query_set_hash,
                     all_converged, last_updated)
                VALUES (:company, :total, :conv, :hash, :all_conv, :now)
            """), {
                "company": company, "total": total, "conv": conv,
                "hash": query_set_hash, "all_conv": all_conv, "now": now,
            })


def update_query_performance(
    company: str,
    query: str,
    query_family: int,
    urls_found: int,
    new_urls: int,
    avg_relevance: float,
    downloaded_ok: int,
    duplicates: int,
):
    engine = get_connection()
    backend = get_database_backend()
    settings = _load_settings()
    low_yield_threshold = settings.get("low_yield_ratio_threshold", 0.05)
    low_yield_min_runs  = settings.get("low_yield_min_runs_before_flag", 3)
    now = _now()

    with engine.begin() as conn:
        row = conn.execute(text("""
            SELECT id, run_count, total_urls_found, total_new_urls_found,
                   downloaded_success_count, duplicate_count
            FROM query_performance
            WHERE company_name = :company AND query_text = :query
        """), {"company": company, "query": query}).fetchone()

        if row:
            qid, run_count, tot_urls, tot_new, dl_ok, dups = row
            new_run_count  = run_count + 1
            new_tot_urls   = tot_urls + urls_found
            new_tot_new    = tot_new + new_urls
            new_dl_ok      = dl_ok + downloaded_ok
            new_dups       = dups + duplicates
            yield_ratio    = new_tot_new / new_tot_urls if new_tot_urls > 0 else 0.0
            is_low_yield   = 1 if (yield_ratio < low_yield_threshold and new_run_count >= low_yield_min_runs) else 0
            if is_low_yield and not row:
                logger.warning("Low-yield query: %s / %s (yield=%.3f)", company, query, yield_ratio)

            conn.execute(text("""
                UPDATE query_performance SET
                    run_count                = :run_count,
                    total_urls_found         = :tot_urls,
                    total_new_urls_found     = :tot_new,
                    avg_relevance_score      = :avg_rel,
                    downloaded_success_count = :dl_ok,
                    duplicate_count          = :dups,
                    yield_ratio              = :yield_ratio,
                    is_low_yield             = :low_yield,
                    last_run_at              = :now
                WHERE id = :qid
            """), {
                "run_count": new_run_count, "tot_urls": new_tot_urls,
                "tot_new": new_tot_new, "avg_rel": avg_relevance,
                "dl_ok": new_dl_ok, "dups": new_dups,
                "yield_ratio": yield_ratio, "low_yield": is_low_yield,
                "now": now, "qid": qid,
            })
        else:
            yield_ratio  = new_urls / urls_found if urls_found > 0 else 0.0
            is_low_yield = 0
            if backend == "postgres":
                conn.execute(text("""
                    INSERT INTO query_performance
                        (company_name, query_text, query_family, run_count,
                         total_urls_found, total_new_urls_found, avg_relevance_score,
                         downloaded_success_count, duplicate_count, yield_ratio,
                         is_low_yield, last_run_at)
                    VALUES (:company, :query, :family, 1, :tot_urls, :tot_new,
                            :avg_rel, :dl_ok, :dups, :yield_ratio, :low_yield, :now)
                    ON CONFLICT DO NOTHING
                """), {
                    "company": company, "query": query, "family": query_family,
                    "tot_urls": urls_found, "tot_new": new_urls,
                    "avg_rel": avg_relevance, "dl_ok": downloaded_ok,
                    "dups": duplicates, "yield_ratio": yield_ratio,
                    "low_yield": is_low_yield, "now": now,
                })
            else:
                conn.execute(text("""
                    INSERT OR IGNORE INTO query_performance
                        (company_name, query_text, query_family, run_count,
                         total_urls_found, total_new_urls_found, avg_relevance_score,
                         downloaded_success_count, duplicate_count, yield_ratio,
                         is_low_yield, last_run_at)
                    VALUES (:company, :query, :family, 1, :tot_urls, :tot_new,
                            :avg_rel, :dl_ok, :dups, :yield_ratio, :low_yield, :now)
                """), {
                    "company": company, "query": query, "family": query_family,
                    "tot_urls": urls_found, "tot_new": new_urls,
                    "avg_rel": avg_relevance, "dl_ok": downloaded_ok,
                    "dups": duplicates, "yield_ratio": yield_ratio,
                    "low_yield": is_low_yield, "now": now,
                })


def is_query_converged(company: str, query: str) -> bool:
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT is_converged FROM query_convergence
            WHERE company_name = :company AND query_text = :query
        """), {"company": company, "query": query}).fetchone()
    return bool(row and row[0])


def is_company_converged(company: str) -> bool:
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT all_converged FROM company_convergence WHERE company_name = :company
        """), {"company": company}).fetchone()
    return bool(row and row[0])


def is_within_run_gap(company: str, query: str) -> bool:
    """Return True if it is too soon to re-run this query (gap not yet elapsed)."""
    engine = get_connection()
    settings = _load_settings()
    converged_gap_days   = settings.get("minimum_run_gap_converged_days", 7)
    unconverged_gap_days = settings.get("minimum_run_gap_unconverged_days", 1)

    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT last_run_at, is_converged FROM query_convergence
            WHERE company_name = :company AND query_text = :query
        """), {"company": company, "query": query}).fetchone()

    if not row or not row[0]:
        return False

    last_run_at_str, is_converged = row
    try:
        last_run = datetime.strptime(last_run_at_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except Exception:
        return False

    gap_days = converged_gap_days if is_converged else unconverged_gap_days
    return datetime.now(timezone.utc) - last_run < timedelta(days=gap_days)


def get_overall_convergence_pct() -> float:
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT COUNT(*) as total,
                   SUM(CASE WHEN all_converged = 1 THEN 1 ELSE 0 END) as conv
            FROM company_convergence
        """)).fetchone()
    if not row or not row[0]:
        return 0.0
    return round((row[1] or 0) / row[0] * 100, 2)


def get_convergence_summary() -> dict:
    engine = get_connection()
    with engine.connect() as conn:
        companies = conn.execute(text("""
            SELECT company_name, total_queries, converged_queries,
                   query_set_hash, all_converged, last_updated
            FROM company_convergence ORDER BY company_name
        """)).mappings().fetchall()
        low_yield = conn.execute(text("""
            SELECT company_name, query_text, yield_ratio, run_count
            FROM query_performance WHERE is_low_yield = 1
        """)).mappings().fetchall()

    overall_pct = get_overall_convergence_pct()
    converged   = [c for c in companies if c["all_converged"]]
    unconverged = [c for c in companies if not c["all_converged"]]

    return {
        "overall_convergence_pct": overall_pct,
        "total_companies":         len(companies),
        "converged_companies":     len(converged),
        "unconverged_companies":   len(unconverged),
        "converged_list":          [dict(c) for c in converged],
        "unconverged_list":        [dict(c) for c in unconverged],
        "low_yield_queries":       [dict(q) for q in low_yield],
    }


def save_run_summary(run_data: dict):
    engine = get_connection()
    backend = get_database_backend()
    with engine.begin() as conn:
        if backend == "postgres":
            conn.execute(text("""
                INSERT INTO runs (run_id, run_number, started_at, completed_at,
                    total_urls_seen, new_urls_found, already_known, downloaded_ok,
                    failed, duplicates_skipped, project_convergence_pct, notes)
                VALUES (:run_id, :run_number, :started_at, :completed_at,
                    :total_urls_seen, :new_urls_found, :already_known, :downloaded_ok,
                    :failed, :duplicates_skipped, :project_convergence_pct, :notes)
                ON CONFLICT (run_id) DO NOTHING
            """), run_data)
        else:
            conn.execute(text("""
                INSERT OR IGNORE INTO runs (run_id, run_number, started_at, completed_at,
                    total_urls_seen, new_urls_found, already_known, downloaded_ok,
                    failed, duplicates_skipped, project_convergence_pct, notes)
                VALUES (:run_id, :run_number, :started_at, :completed_at,
                    :total_urls_seen, :new_urls_found, :already_known, :downloaded_ok,
                    :failed, :duplicates_skipped, :project_convergence_pct, :notes)
            """), run_data)


def get_unconverged_queries(company: str) -> list:
    engine = get_connection()
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT query_text FROM query_convergence
            WHERE company_name = :company AND is_converged = 0
        """), {"company": company}).fetchall()
    return [r[0] for r in rows]


def get_domain_stats() -> dict:
    engine = get_connection()
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT domain,
                   COUNT(*) as total_urls,
                   SUM(CASE WHEN last_download_status = 'Downloaded' THEN 1 ELSE 0 END) as downloaded
            FROM urls GROUP BY domain ORDER BY total_urls DESC
        """)).fetchall()
    return {r[0]: {"total": r[1], "downloaded": r[2] or 0} for r in rows}


def get_low_yield_queries() -> list:
    engine = get_connection()
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT company_name, query_text, yield_ratio, run_count
            FROM query_performance WHERE is_low_yield = 1
        """)).mappings().fetchall()
    return [dict(r) for r in rows]


def get_next_doc_number() -> int:
    engine = get_connection()
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT doc_id FROM urls WHERE doc_id IS NOT NULL ORDER BY doc_id DESC LIMIT 1
        """)).fetchone()
    if not row:
        return 1
    try:
        return int(row[0].replace("DOC_", "")) + 1
    except Exception:
        return 1


def export_metadata_to_duckdb():
    import duckdb
    from pathlib import Path

    engine = get_connection()
    db_path = Path(__file__).parent.parent / "data" / "metadata" / "analytics.duckdb"
    db_path.parent.mkdir(parents=True, exist_ok=True)

    tables = ["urls", "url_company_map", "query_convergence", "query_performance",
              "company_convergence", "content_fingerprints", "runs"]

    duck = duckdb.connect(str(db_path))
    with engine.connect() as conn:
        for table in tables:
            try:
                rows = conn.execute(text(f"SELECT * FROM {table}")).mappings().fetchall()
                if not rows:
                    continue
                cols = list(rows[0].keys())
                duck.execute(f"DROP TABLE IF EXISTS {table}")
                col_defs = ", ".join(f'"{c}" VARCHAR' for c in cols)
                duck.execute(f"CREATE TABLE {table} ({col_defs})")
                placeholders = ", ".join(["?" for _ in cols])
                duck.executemany(
                    f"INSERT INTO {table} VALUES ({placeholders})",
                    [[str(r[c]) if r[c] is not None else None for c in cols] for r in rows],
                )
                logger.info("Exported %d rows from %s to DuckDB", len(rows), table)
            except Exception as e:
                logger.warning("DuckDB export skipped for %s: %s", table, e)
    duck.close()
    logger.info("DuckDB export complete: %s", db_path)
