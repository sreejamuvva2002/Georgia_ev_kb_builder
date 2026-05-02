"""
Database connection manager.
Primary: PostgreSQL (when DATABASE_URL env var is set).
Fallback: SQLite at the path from database.yaml.
Migrations are idempotent — safe to run on every startup.
"""

import logging
import os
from pathlib import Path

import yaml
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

logger = logging.getLogger(__name__)

_engine = None
_config = None

CONFIG_PATH = Path(__file__).parent.parent / "config" / "database.yaml"


def load_database_config() -> dict:
    global _config
    if _config is None:
        with open(CONFIG_PATH, "r") as f:
            _config = yaml.safe_load(f)
    return _config


def get_database_backend() -> str:
    cfg = load_database_config()
    url_env = cfg.get("database_url_env", "DATABASE_URL")
    db_url = os.getenv(url_env, "")
    return "postgres" if db_url.strip() else "sqlite"


def get_connection():
    global _engine
    if _engine is not None:
        return _engine

    cfg = load_database_config()
    backend = get_database_backend()

    if backend == "postgres":
        url_env = cfg.get("database_url_env", "DATABASE_URL")
        db_url = os.getenv(url_env)
        logger.info("Connecting to PostgreSQL")
        _engine = create_engine(db_url, pool_pre_ping=True)
    else:
        fallback = cfg.get("sqlite_fallback_path", "data/metadata/url_registry.db")
        db_path = Path(__file__).parent.parent / fallback
        db_path.parent.mkdir(parents=True, exist_ok=True)
        logger.info("Connecting to SQLite: %s", db_path)
        _engine = create_engine(f"sqlite:///{db_path}", connect_args={"check_same_thread": False})

    return _engine


def close_connection():
    global _engine
    if _engine is not None:
        _engine.dispose()
        _engine = None


# ---------------------------------------------------------------------------
# DDL helpers
# ---------------------------------------------------------------------------

_URLS_DDL = """
CREATE TABLE IF NOT EXISTS urls (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    url                         TEXT NOT NULL,
    normalized_url              TEXT,
    domain                      TEXT,
    doc_id                      TEXT,
    storage_backend             TEXT,
    bucket_name                 TEXT,
    object_key                  TEXT,
    cloud_uri                   TEXT,
    upload_status               TEXT DEFAULT 'Not Enabled',
    uploaded_at                 TEXT,
    upload_etag                 TEXT,
    upload_version_id           TEXT,
    upload_size_mb              REAL,
    presigned_url_last_created_at TEXT,
    local_retention_policy      TEXT DEFAULT 'keep',
    local_file_exists           INTEGER DEFAULT 0,
    local_deleted_at            TEXT,
    final_url                   TEXT,
    was_redirected              INTEGER DEFAULT 0,
    http_status                 INTEGER,
    source_backend              TEXT,
    first_discovered_at         TEXT,
    last_seen_at                TEXT,
    discovered_by_query         TEXT,
    discovered_for_company      TEXT,
    search_backend              TEXT,
    search_title                TEXT,
    search_snippet              TEXT,
    search_score                REAL,
    content_type_detected       TEXT,
    file_extension              TEXT,
    content_fingerprint         TEXT,
    duplicate_of_url            TEXT,
    is_duplicate                INTEGER DEFAULT 0,
    content_last_modified       TEXT,
    etag                        TEXT,
    response_time_ms            INTEGER,
    download_attempts           INTEGER DEFAULT 0,
    last_download_status        TEXT,
    last_download_at            TEXT,
    file_path                   TEXT,
    file_size_mb                REAL,
    is_extracted                INTEGER DEFAULT 0,
    relevance_score             REAL,
    priority_domain             INTEGER DEFAULT 0,
    blocked                     INTEGER DEFAULT 0,
    notes                       TEXT
)
"""

_URLS_DDL_PG = """
CREATE TABLE IF NOT EXISTS urls (
    id                          SERIAL PRIMARY KEY,
    url                         TEXT NOT NULL,
    normalized_url              TEXT,
    domain                      TEXT,
    doc_id                      TEXT,
    storage_backend             TEXT,
    bucket_name                 TEXT,
    object_key                  TEXT,
    cloud_uri                   TEXT,
    upload_status               TEXT DEFAULT 'Not Enabled',
    uploaded_at                 TEXT,
    upload_etag                 TEXT,
    upload_version_id           TEXT,
    upload_size_mb              REAL,
    presigned_url_last_created_at TEXT,
    local_retention_policy      TEXT DEFAULT 'keep',
    local_file_exists           INTEGER DEFAULT 0,
    local_deleted_at            TEXT,
    final_url                   TEXT,
    was_redirected              INTEGER DEFAULT 0,
    http_status                 INTEGER,
    source_backend              TEXT,
    first_discovered_at         TEXT,
    last_seen_at                TEXT,
    discovered_by_query         TEXT,
    discovered_for_company      TEXT,
    search_backend              TEXT,
    search_title                TEXT,
    search_snippet              TEXT,
    search_score                REAL,
    content_type_detected       TEXT,
    file_extension              TEXT,
    content_fingerprint         TEXT,
    duplicate_of_url            TEXT,
    is_duplicate                INTEGER DEFAULT 0,
    content_last_modified       TEXT,
    etag                        TEXT,
    response_time_ms            INTEGER,
    download_attempts           INTEGER DEFAULT 0,
    last_download_status        TEXT,
    last_download_at            TEXT,
    file_path                   TEXT,
    file_size_mb                REAL,
    is_extracted                INTEGER DEFAULT 0,
    relevance_score             REAL,
    priority_domain             INTEGER DEFAULT 0,
    blocked                     INTEGER DEFAULT 0,
    notes                       TEXT
)
"""

_URL_COMPANY_MAP_DDL = """
CREATE TABLE IF NOT EXISTS url_company_map (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    url             TEXT NOT NULL,
    company_name    TEXT NOT NULL,
    discovered_by_query TEXT,
    discovered_at   TEXT,
    UNIQUE(url, company_name)
)
"""

_URL_COMPANY_MAP_DDL_PG = """
CREATE TABLE IF NOT EXISTS url_company_map (
    id              SERIAL PRIMARY KEY,
    url             TEXT NOT NULL,
    company_name    TEXT NOT NULL,
    discovered_by_query TEXT,
    discovered_at   TEXT,
    UNIQUE(url, company_name)
)
"""

_QUERY_CONVERGENCE_DDL = """
CREATE TABLE IF NOT EXISTS query_convergence (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    company_name        TEXT NOT NULL,
    query_text          TEXT NOT NULL,
    query_family        INTEGER,
    query_set_hash      TEXT,
    temporal_variant    TEXT,
    total_runs          INTEGER DEFAULT 0,
    last_run_id         TEXT,
    last_run_at         TEXT,
    urls_found_last_run INTEGER DEFAULT 0,
    new_urls_last_run   INTEGER DEFAULT 0,
    consecutive_no_new  INTEGER DEFAULT 0,
    is_converged        INTEGER DEFAULT 0,
    UNIQUE(company_name, query_text)
)
"""

_QUERY_CONVERGENCE_DDL_PG = """
CREATE TABLE IF NOT EXISTS query_convergence (
    id                  SERIAL PRIMARY KEY,
    company_name        TEXT NOT NULL,
    query_text          TEXT NOT NULL,
    query_family        INTEGER,
    query_set_hash      TEXT,
    temporal_variant    TEXT,
    total_runs          INTEGER DEFAULT 0,
    last_run_id         TEXT,
    last_run_at         TEXT,
    urls_found_last_run INTEGER DEFAULT 0,
    new_urls_last_run   INTEGER DEFAULT 0,
    consecutive_no_new  INTEGER DEFAULT 0,
    is_converged        INTEGER DEFAULT 0,
    UNIQUE(company_name, query_text)
)
"""

_QUERY_PERFORMANCE_DDL = """
CREATE TABLE IF NOT EXISTS query_performance (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    company_name            TEXT NOT NULL,
    query_text              TEXT NOT NULL,
    query_family            INTEGER,
    run_count               INTEGER DEFAULT 0,
    total_urls_found        INTEGER DEFAULT 0,
    total_new_urls_found    INTEGER DEFAULT 0,
    avg_relevance_score     REAL DEFAULT 0.0,
    downloaded_success_count INTEGER DEFAULT 0,
    duplicate_count         INTEGER DEFAULT 0,
    yield_ratio             REAL DEFAULT 0.0,
    is_low_yield            INTEGER DEFAULT 0,
    last_run_at             TEXT,
    UNIQUE(company_name, query_text)
)
"""

_QUERY_PERFORMANCE_DDL_PG = """
CREATE TABLE IF NOT EXISTS query_performance (
    id                      SERIAL PRIMARY KEY,
    company_name            TEXT NOT NULL,
    query_text              TEXT NOT NULL,
    query_family            INTEGER,
    run_count               INTEGER DEFAULT 0,
    total_urls_found        INTEGER DEFAULT 0,
    total_new_urls_found    INTEGER DEFAULT 0,
    avg_relevance_score     REAL DEFAULT 0.0,
    downloaded_success_count INTEGER DEFAULT 0,
    duplicate_count         INTEGER DEFAULT 0,
    yield_ratio             REAL DEFAULT 0.0,
    is_low_yield            INTEGER DEFAULT 0,
    last_run_at             TEXT,
    UNIQUE(company_name, query_text)
)
"""

_COMPANY_CONVERGENCE_DDL = """
CREATE TABLE IF NOT EXISTS company_convergence (
    company_name        TEXT PRIMARY KEY,
    total_queries       INTEGER DEFAULT 0,
    converged_queries   INTEGER DEFAULT 0,
    query_set_hash      TEXT,
    all_converged       INTEGER DEFAULT 0,
    last_updated        TEXT
)
"""

_CONTENT_FINGERPRINTS_DDL = """
CREATE TABLE IF NOT EXISTS content_fingerprints (
    fingerprint         TEXT PRIMARY KEY,
    first_url           TEXT,
    first_file_path     TEXT,
    first_bucket_name   TEXT,
    first_object_key    TEXT,
    first_cloud_uri     TEXT,
    first_seen_at       TEXT,
    duplicate_count     INTEGER DEFAULT 0
)
"""

_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS runs (
    run_id                  TEXT PRIMARY KEY,
    run_number              INTEGER,
    started_at              TEXT,
    completed_at            TEXT,
    total_urls_seen         INTEGER DEFAULT 0,
    new_urls_found          INTEGER DEFAULT 0,
    already_known           INTEGER DEFAULT 0,
    downloaded_ok           INTEGER DEFAULT 0,
    failed                  INTEGER DEFAULT 0,
    duplicates_skipped      INTEGER DEFAULT 0,
    project_convergence_pct REAL DEFAULT 0.0,
    notes                   TEXT
)
"""

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_urls_normalized_url ON urls(normalized_url)",
    "CREATE INDEX IF NOT EXISTS idx_urls_doc_id ON urls(doc_id)",
    "CREATE INDEX IF NOT EXISTS idx_urls_object_key ON urls(object_key)",
    "CREATE INDEX IF NOT EXISTS idx_urls_content_fingerprint ON urls(content_fingerprint)",
    "CREATE INDEX IF NOT EXISTS idx_urls_last_download_status ON urls(last_download_status)",
    "CREATE INDEX IF NOT EXISTS idx_url_company_map ON url_company_map(company_name, url)",
    "CREATE INDEX IF NOT EXISTS idx_query_convergence ON query_convergence(company_name, is_converged)",
]


def init_schema():
    engine = get_connection()
    backend = get_database_backend()

    urls_ddl         = _URLS_DDL_PG         if backend == "postgres" else _URLS_DDL
    ucm_ddl          = _URL_COMPANY_MAP_DDL_PG if backend == "postgres" else _URL_COMPANY_MAP_DDL
    qconv_ddl        = _QUERY_CONVERGENCE_DDL_PG if backend == "postgres" else _QUERY_CONVERGENCE_DDL
    qperf_ddl        = _QUERY_PERFORMANCE_DDL_PG if backend == "postgres" else _QUERY_PERFORMANCE_DDL

    statements = [
        urls_ddl,
        ucm_ddl,
        qconv_ddl,
        qperf_ddl,
        _COMPANY_CONVERGENCE_DDL,
        _CONTENT_FINGERPRINTS_DDL,
        _RUNS_DDL,
    ] + _INDEXES

    with engine.begin() as conn:
        for stmt in statements:
            try:
                conn.execute(text(stmt))
            except Exception as e:
                # Index-already-exists or similar — safe to ignore
                logger.debug("Schema statement skipped (already exists?): %s", e)

    logger.info("Schema initialized (idempotent)")


def run_migrations():
    init_schema()
