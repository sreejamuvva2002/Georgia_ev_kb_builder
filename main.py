"""
georgia_ev_kb_builder — Phase 1 pipeline entry point.

Modes:
  full             Run full pipeline for all 205 companies
  pilot            Run first 10 companies only
  retry-only       Retry previously failed downloads
  resume           Resume from last checkpoint
  single-company   Run pipeline for one company (--company NAME)
  convergence-check Print convergence stats (no search/download)
  verify-storage   Test Backblaze B2 connection
  export-duckdb    Export metadata to DuckDB analytics file
  retrieve-doc     Download a raw doc from B2 (--doc-id or --object-key)
"""

import argparse
import json
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import yaml
from dotenv import load_dotenv
from tqdm import tqdm

load_dotenv()

REPO_ROOT = Path(__file__).parent
sys.path.insert(0, str(REPO_ROOT))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("main")

CHECKPOINT_DIR = REPO_ROOT / "checkpoints"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _load_settings() -> dict:
    with open(REPO_ROOT / "config" / "settings.yaml") as f:
        return yaml.safe_load(f)


def _load_storage_config() -> dict:
    with open(REPO_ROOT / "config" / "storage.yaml") as f:
        return yaml.safe_load(f)


def _save_checkpoint(run_id: str, completed_companies: list):
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
    path = CHECKPOINT_DIR / f"{run_id}_checkpoint.json"
    with open(path, "w") as f:
        json.dump({"run_id": run_id, "completed": completed_companies}, f)


def _load_checkpoint(run_id: str) -> list:
    path = CHECKPOINT_DIR / f"{run_id}_checkpoint.json"
    if path.exists():
        with open(path) as f:
            data = json.load(f)
        return data.get("completed", [])
    return []


def _find_latest_checkpoint() -> dict | None:
    if not CHECKPOINT_DIR.exists():
        return None
    checkpoints = sorted(CHECKPOINT_DIR.glob("*_checkpoint.json"), key=lambda p: p.stat().st_mtime)
    if not checkpoints:
        return None
    with open(checkpoints[-1]) as f:
        return json.load(f)


# ---------------------------------------------------------------------------
# verify-storage mode
# ---------------------------------------------------------------------------

def run_verify_storage():
    from src import storage as stor
    import time as _time

    print("Verifying Backblaze B2 connection...")
    try:
        client = stor.get_storage_client()
        bucket = os.getenv(stor.load_storage_config()["bucket_name_env"])
        test_key = f"_test_verify_{int(_time.time())}.txt"
        test_content = b"georgia_ev_kb_builder verify test"

        # Upload
        result = stor.upload_bytes(test_content, test_key)
        if result["upload_status"] != "Uploaded":
            print(f"FAIL: Upload test object failed. Notes: {result.get('notes')}")
            sys.exit(1)

        # Verify existence + size
        if not stor.object_exists(test_key):
            print("FAIL: Test object not found after upload")
            sys.exit(1)

        meta = stor.get_object_metadata(test_key)
        if meta["size"] != len(test_content):
            print(f"FAIL: Size mismatch. Expected {len(test_content)}, got {meta['size']}")
            sys.exit(1)

        # Delete
        client.delete_object(Bucket=bucket, Key=test_key)
        print(f"SUCCESS: B2 connection verified (bucket={bucket})")

    except Exception as e:
        print(f"FAIL: {e}")
        sys.exit(1)


# ---------------------------------------------------------------------------
# retrieve-doc mode
# ---------------------------------------------------------------------------

def run_retrieve_doc(doc_id: str, object_key: str, target_path: str):
    from src import tracker as trk
    from src import storage as stor

    trk.init_db()

    if object_key:
        key = object_key
    elif doc_id:
        record = trk.get_by_doc_id(doc_id)
        if not record:
            print(f"ERROR: doc_id {doc_id} not found in registry")
            sys.exit(1)
        key = record.get("object_key")
        if not key:
            print(f"ERROR: No object_key for doc_id {doc_id}")
            sys.exit(1)
    else:
        print("ERROR: Provide --doc-id or --object-key")
        sys.exit(1)

    target = Path(target_path) if target_path else REPO_ROOT / "data" / "retrieved" / Path(key).name
    stor.download_object(key, target)
    print(f"Downloaded {key} -> {target}")


# ---------------------------------------------------------------------------
# export-duckdb mode
# ---------------------------------------------------------------------------

def run_export_duckdb():
    from src import tracker as trk
    trk.init_db()
    trk.export_metadata_to_duckdb()
    print("DuckDB export complete.")


# ---------------------------------------------------------------------------
# convergence-check mode
# ---------------------------------------------------------------------------

def run_convergence_check():
    from src import tracker as trk
    trk.init_db()
    summary = trk.get_convergence_summary()
    pct = summary["overall_convergence_pct"]
    print(f"\nOverall convergence: {pct:.1f}%")
    print(f"Total companies tracked: {summary['total_companies']}")
    print(f"  Converged:   {summary['converged_companies']}")
    print(f"  Unconverged: {summary['unconverged_companies']}")
    if summary["low_yield_queries"]:
        print(f"\nLow-yield queries flagged: {len(summary['low_yield_queries'])}")
        for q in summary["low_yield_queries"][:10]:
            print(f"  {q['company_name']}: {q['query_text'][:60]}  (yield={q['yield_ratio']:.3f}, runs={q['run_count']})")
    if pct < 95.0:
        print("\n=> Re-run recommended (project convergence < 95%)")
    else:
        print("\n=> Project is converged (>= 95%)")


# ---------------------------------------------------------------------------
# Main pipeline (full / pilot / retry-only / resume / single-company)
# ---------------------------------------------------------------------------

def _download_batch(urls_to_download: list, tracker, settings: dict) -> list:
    """Download a batch of URLs with concurrency=2."""
    from src import downloader as dl

    max_concurrent = settings.get("max_concurrent_downloads", 2)
    results = []

    with ThreadPoolExecutor(max_workers=max_concurrent) as executor:
        futures = {
            executor.submit(
                dl.download_url,
                item["url"],
                item["company_name"],
                item["doc_id"],
                tracker,
            ): item
            for item in urls_to_download
        }
        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as e:
                item = futures[future]
                logger.error("Download exception for %s: %s", item["url"], e)
                results.append({
                    "url":             item["url"],
                    "company_name":    item["company_name"],
                    "doc_id":          item["doc_id"],
                    "download_status": "Failed - Connection Error",
                    "downloaded":      "No",
                    "notes":           str(e),
                    "upload_status":   "Not Enabled",
                })

    return results


def run_pipeline(mode: str, args: argparse.Namespace):
    from src import tracker as trk
    from src import searcher
    from src import downloader as dl
    from src import framework_updater as fu

    settings   = _load_settings()
    stor_cfg   = _load_storage_config()
    run_start  = datetime.now(timezone.utc)
    timestamp  = run_start.strftime("%Y%m%d_%H%M%S")
    run_id     = args.run_id if args.run_id else f"run_{timestamp}"
    batch_size = settings.get("download_batch_size", 10)
    chk_every  = settings.get("checkpoint_every_n_companies", 5)

    # --- Step 1: Init ---
    logger.info("=== georgia_ev_kb_builder | run_id=%s | mode=%s ===", run_id, mode)

    trk.init_db()
    fu.start_writer_thread()

    companies = searcher.load_companies()

    # Apply mode filters
    if mode == "pilot":
        companies = companies[: settings.get("pilot_companies", 10)]
        logger.info("Pilot mode: processing %d companies", len(companies))
    elif mode == "single-company":
        if not args.company:
            logger.error("--company required for single-company mode")
            fu.stop_writer_thread()
            sys.exit(1)
        companies = [c for c in companies if c["company_name"].lower() == args.company.lower()]
        if not companies:
            logger.error("Company '%s' not found in companies.json", args.company)
            fu.stop_writer_thread()
            sys.exit(1)

    # Validate Tavily API key
    if mode not in ("retry-only",):
        api_key = os.getenv("TAVILY_API_KEY", "").strip()
        if not api_key:
            logger.warning("TAVILY_API_KEY not set — search will return empty results")

    # Validate B2 if upload enabled
    upload_enabled = stor_cfg.get("upload_after_download", True)
    if upload_enabled:
        try:
            from src import storage as stor
            stor.get_storage_client()
            logger.info("B2 storage client initialised")
        except EnvironmentError as e:
            logger.warning("B2 not configured (%s) — uploads disabled for this run", e)
            upload_enabled = False

    # Resume: load checkpoint
    completed_companies = []
    if mode == "resume" or (not args.fresh_start and mode in ("full", "pilot")):
        ckpt = _find_latest_checkpoint()
        if ckpt:
            completed_companies = ckpt.get("completed", [])
            logger.info("Resuming: skipping %d already-completed companies", len(completed_companies))

    # --- Step 2: Company loop ---
    run_stats = {
        "run_id":                run_id,
        "run_number":            1,
        "started_at":            _now(),
        "completed_at":          None,
        "total_urls_seen":       0,
        "new_urls_found":        0,
        "already_known":         0,
        "downloaded_ok":         0,
        "failed":                0,
        "duplicates_skipped":    0,
        "project_convergence_pct": 0.0,
        "notes":                 None,
    }

    pending_downloads = []  # accumulate across queries for this company
    company_count = 0

    for company in tqdm(companies, desc="Companies"):
        cname = company["company_name"]

        if cname in completed_companies:
            logger.debug("Skipping already-completed company: %s", cname)
            continue

        try:
            # Check convergence
            if trk.is_company_converged(cname):
                logger.info("Skipping converged company: %s", cname)
                completed_companies.append(cname)
                continue

            if mode != "retry-only":
                # URL Discovery
                logger.info("Searching: %s", cname)
                search_stats = searcher.collect_for_company(company, trk, run_id)

                run_stats["total_urls_seen"] += search_stats.get("total_urls_seen", 0)
                run_stats["new_urls_found"]  += search_stats.get("new_urls", 0)
                run_stats["already_known"]   += search_stats.get("known_urls", 0)

                # Collect new URLs for download
                new_url_items = [
                    item for item in search_stats.get("per_query", [])
                    if item.get("is_new") and not searcher.is_blocked(item["url"])
                ]

                # Deduplicate within this company's results
                seen_in_batch = set()
                for item in new_url_items:
                    u = item["url"]
                    if u in seen_in_batch:
                        continue
                    seen_in_batch.add(u)
                    doc_id = dl.generate_doc_id(trk)
                    pending_downloads.append({
                        "url":          u,
                        "company_name": cname,
                        "doc_id":       doc_id,
                        "search_title":   item.get("title"),
                        "search_snippet": item.get("snippet"),
                        "search_score":   item.get("search_score"),
                        "relevance_score": item.get("relevance_score"),
                    })

                # Process in batches of batch_size
                while len(pending_downloads) >= batch_size:
                    batch = pending_downloads[:batch_size]
                    pending_downloads = pending_downloads[batch_size:]
                    _process_download_batch(batch, trk, fu, run_stats, run_id, settings)

            completed_companies.append(cname)
            company_count += 1

            if company_count % chk_every == 0:
                _save_checkpoint(run_id, completed_companies)
                logger.info("Checkpoint saved (%d companies done)", company_count)

        except Exception as e:
            logger.error("Error processing company '%s': %s", cname, e, exc_info=True)

    # Flush remaining downloads
    if pending_downloads:
        _process_download_batch(pending_downloads, trk, fu, run_stats, run_id, settings)

    # --- Step 3: Retry failed ---
    if mode != "convergence-check":
        logger.info("Retrying failed downloads...")
        retry_result = dl.retry_failed(trk)
        logger.info("Retry: %d succeeded, %d still failed", retry_result["succeeded"], retry_result["still_failed"])

    # --- Step 4: Convergence report ---
    summary = trk.get_convergence_summary()
    convergence_pct = summary["overall_convergence_pct"]
    run_stats["project_convergence_pct"] = convergence_pct

    fu.write_convergence_report(summary)

    for company_data in summary.get("converged_list", []) + summary.get("unconverged_list", []):
        fu.enqueue_convergence_update({
            "company_name":      company_data.get("company_name"),
            "total_queries":     company_data.get("total_queries"),
            "converged_queries": company_data.get("converged_queries"),
            "query_set_hash":    company_data.get("query_set_hash"),
            "all_converged":     company_data.get("all_converged"),
        })

    # --- Step 5: Final summary ---
    run_end = datetime.now(timezone.utc)
    duration_min = round((run_end - run_start).total_seconds() / 60, 2)
    run_stats["completed_at"] = _now()

    trk.save_run_summary({
        **run_stats,
        "project_convergence_pct": convergence_pct,
    })
    fu.enqueue_run_summary({
        "run_id":             run_id,
        "run_number":         run_stats["run_number"],
        "date":               _now(),
        "total_urls":         run_stats["total_urls_seen"],
        "new_urls":           run_stats["new_urls_found"],
        "downloads_ok":       run_stats["downloaded_ok"],
        "downloads_failed":   run_stats["failed"],
        "duplicates_skipped": run_stats["duplicates_skipped"],
        "convergence_pct":    convergence_pct,
        "duration_minutes":   duration_min,
        "notes":              None,
    })

    _save_checkpoint(run_id, completed_companies)
    fu.stop_writer_thread()

    print("\n" + "=" * 60)
    print(f"  Run ID:            {run_id}")
    print(f"  Duration:          {duration_min} minutes")
    print(f"  URLs seen:         {run_stats['total_urls_seen']}")
    print(f"  New URLs:          {run_stats['new_urls_found']}")
    print(f"  Downloaded OK:     {run_stats['downloaded_ok']}")
    print(f"  Duplicate content: {run_stats['duplicates_skipped']}")
    print(f"  Failed:            {run_stats['failed']}")
    print(f"  Convergence:       {convergence_pct:.1f}%")
    if convergence_pct < 95.0:
        print("  => Re-run recommended (project convergence < 95%)")
    else:
        print("  => Project converged (>= 95%)")
    print("=" * 60)


def _process_download_batch(batch: list, trk, fu, run_stats: dict, run_id: str, settings: dict):
    from src import downloader as dl

    results = _download_batch(batch, trk, settings)

    for result in results:
        url = result.get("url")
        status = result.get("download_status", "")

        if status == "Downloaded":
            run_stats["downloaded_ok"] += 1
        elif status == "Duplicate Content":
            run_stats["duplicates_skipped"] += 1
        elif status.startswith("Failed"):
            run_stats["failed"] += 1

        # Update DB
        trk.mark_downloaded(
            url=url,
            doc_id=result.get("doc_id"),
            status=status,
            file_path=result.get("file_path"),
            content_type=result.get("content_type"),
            fingerprint=result.get("content_fingerprint"),
            last_modified=result.get("content_last_modified"),
            etag=result.get("etag"),
            file_size_mb=result.get("file_size_mb"),
            final_url=result.get("final_url"),
            was_redirected=result.get("was_redirected", False),
            http_status=result.get("http_status"),
            source_backend=result.get("source_backend", "httpx"),
            response_time_ms=result.get("response_time_ms"),
            local_retention_policy=result.get("local_retention_policy", "keep"),
        )
        if result.get("object_key"):
            trk.mark_uploaded(url, result)

        # Enqueue Excel writes
        fu.enqueue_download_row({**result, "run_id": run_id})
        fu.enqueue_registry_row({
            "doc_id":              result.get("doc_id"),
            "document_name":       Path(result["file_path"]).name if result.get("file_path") else url,
            "document_type":       result.get("file_type"),
            "category":            None,
            "sub_category":        None,
            "source":              "tavily",
            "source_url":          url,
            "file_path":           result.get("file_path"),
            "file_size_mb":        result.get("file_size_mb"),
            "date_acquired":       _now(),
            "processing_status":   "Downloaded" if status == "Downloaded" else status,
            "company_name":        result.get("company_name"),
            "content_fingerprint": result.get("content_fingerprint"),
            "etag":                result.get("etag"),
            "content_last_modified": result.get("content_last_modified"),
            "notes":               result.get("notes"),
            "storage_backend":     result.get("storage_backend"),
            "bucket_name":         result.get("bucket_name"),
            "object_key":          result.get("object_key"),
            "cloud_uri":           result.get("cloud_uri"),
            "upload_status":       result.get("upload_status", "Not Enabled"),
        })


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="georgia_ev_kb_builder Phase 1 pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--mode",
        choices=[
            "full", "pilot", "retry-only", "resume",
            "single-company", "convergence-check",
            "verify-storage", "export-duckdb", "retrieve-doc",
        ],
        default="pilot",
        help="Pipeline mode",
    )
    parser.add_argument("--company",     help="Company name for single-company mode")
    parser.add_argument("--run-id",      help="Override auto-generated run ID")
    parser.add_argument("--fresh-start", action="store_true", help="Ignore existing checkpoints")
    parser.add_argument("--doc-id",      help="Document ID for retrieve-doc mode")
    parser.add_argument("--object-key",  help="B2 object key for retrieve-doc mode")
    parser.add_argument("--target-path", help="Target path for retrieve-doc mode")

    args = parser.parse_args()

    if args.mode == "verify-storage":
        run_verify_storage()
    elif args.mode == "export-duckdb":
        run_export_duckdb()
    elif args.mode == "convergence-check":
        run_convergence_check()
    elif args.mode == "retrieve-doc":
        run_retrieve_doc(args.doc_id, args.object_key, args.target_path)
    else:
        run_pipeline(args.mode, args)


if __name__ == "__main__":
    main()
