"""
Single writer thread for all Excel operations.
All other code calls enqueue_* functions only — never writes to Excel directly.
"""

import logging
import queue
import threading
from datetime import datetime, timezone
from pathlib import Path

from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

logger = logging.getLogger(__name__)

OUTPUTS_DIR = Path(__file__).parent.parent / "outputs"

DOWNLOAD_LOG_PATH    = OUTPUTS_DIR / "download_log.xlsx"
RAG_FRAMEWORK_PATH   = OUTPUTS_DIR / "RAG_Framework_Live.xlsx"
CONVERGENCE_REPORT_PATH = OUTPUTS_DIR / "convergence_report.xlsx"

_write_queue = queue.Queue()
_writer_thread = None
_stop_event = threading.Event()

# ---------------------------------------------------------------------------
# Column definitions
# ---------------------------------------------------------------------------

DOWNLOAD_LOG_COLS = [
    "Document_ID", "Company_Name", "URL", "File_Type", "File_Path",
    "File_Size_MB", "Downloaded", "Download_Status", "Download_Date",
    "Final_URL", "Was_Redirected", "HTTP_Status", "Source_Backend",
    "Response_Time_MS", "Content_Fingerprint", "Is_Duplicate",
    "Duplicate_Of", "Relevance_Score", "Priority_Domain",
    "Search_Backend", "Search_Title", "Search_Snippet", "Search_Score",
    "Run_ID", "Notes", "Storage_Backend", "Bucket_Name",
    "Object_Key", "Cloud_URI", "Upload_Status",
]

DOCUMENT_REGISTRY_COLS = [
    "Document_ID", "Document_Name", "Document_Type", "Category",
    "Sub_Category", "Source", "Source_URL", "File_Path", "File_Size_MB",
    "Date_Acquired", "Processing_Status", "Company_Name",
    "Content_Fingerprint", "ETag", "Content_Last_Modified", "Notes",
    "Storage_Backend", "Bucket_Name", "Object_Key", "Cloud_URI",
    "Upload_Status",
]

PROCESSING_LOG_COLS = [
    "Log_ID", "Document_ID", "Document_Name", "Stage_ID", "Stage_Name",
    "Status", "Start_Time", "End_Time", "Records_Processed",
    "Error_Message", "Notes",
]

CONVERGENCE_SUMMARY_COLS = [
    "Company_Name", "Total_Queries", "Converged_Queries",
    "Query_Set_Hash", "All_Converged", "Last_Updated",
]

RUN_HISTORY_COLS = [
    "Run_ID", "Run_Number", "Date", "Total_URLs", "New_URLs",
    "Downloads_OK", "Downloads_Failed", "Duplicates_Skipped",
    "Convergence_Pct", "Duration_Minutes", "Notes",
]


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _header_fill():
    return PatternFill(start_color="1F4E79", end_color="1F4E79", fill_type="solid")


def _header_font():
    return Font(color="FFFFFF", bold=True)


def _ensure_workbook(path: Path, sheets: dict) -> None:
    """Create workbook with given sheets {name: [col_headers]} if it doesn't exist."""
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    first = True
    for sheet_name, cols in sheets.items():
        if first:
            ws = wb.active
            ws.title = sheet_name
            first = False
        else:
            ws = wb.create_sheet(sheet_name)
        ws.append(cols)
        for i, _ in enumerate(cols, 1):
            cell = ws.cell(row=1, column=i)
            cell.fill = _header_fill()
            cell.font = _header_font()
            ws.column_dimensions[get_column_letter(i)].width = 20
    wb.save(path)


def _append_row(path: Path, sheet_name: str, row_data: list) -> None:
    wb = load_workbook(path)
    if sheet_name not in wb.sheetnames:
        wb.create_sheet(sheet_name)
    ws = wb[sheet_name]
    ws.append(row_data)
    wb.save(path)


def _upsert_convergence_row(stats: dict) -> None:
    path = RAG_FRAMEWORK_PATH
    _ensure_workbook(path, {
        "Document_Registry":  DOCUMENT_REGISTRY_COLS,
        "Processing_Log":     PROCESSING_LOG_COLS,
        "Convergence_Summary": CONVERGENCE_SUMMARY_COLS,
        "Run_History":        RUN_HISTORY_COLS,
    })
    wb = load_workbook(path)
    ws = wb["Convergence_Summary"]

    company = stats.get("company_name", "")
    # Find existing row or append
    target_row = None
    for row in ws.iter_rows(min_row=2):
        if row[0].value == company:
            target_row = row[0].row
            break

    row_vals = [
        company,
        stats.get("total_queries"),
        stats.get("converged_queries"),
        stats.get("query_set_hash"),
        "Yes" if stats.get("all_converged") else "No",
        _now(),
    ]

    if target_row:
        for col_idx, val in enumerate(row_vals, 1):
            ws.cell(row=target_row, column=col_idx, value=val)
    else:
        ws.append(row_vals)

    wb.save(path)


def _process_item(item: dict) -> None:
    kind = item.get("type")
    data = item.get("data", {})

    try:
        if kind == "download_row":
            _ensure_workbook(DOWNLOAD_LOG_PATH, {"Download_Log": DOWNLOAD_LOG_COLS})
            local_policy = data.get("local_retention_policy", "keep")
            upload_status = data.get("upload_status", "Not Enabled")
            dl_status = data.get("download_status", "")

            if local_policy == "keep":
                downloaded = "Yes" if (data.get("file_path") and data.get("file_size_mb", 0) > 0) else "No"
            else:
                downloaded = "Yes" if upload_status == "Upload Verified" else "No"

            row = [
                data.get("doc_id"),
                data.get("company_name"),
                data.get("url"),
                data.get("file_type"),
                data.get("file_path"),
                data.get("file_size_mb"),
                downloaded,
                dl_status,
                _now(),
                data.get("final_url"),
                "Yes" if data.get("was_redirected") else "No",
                data.get("http_status"),
                data.get("source_backend"),
                data.get("response_time_ms"),
                data.get("content_fingerprint"),
                "Yes" if data.get("is_duplicate") else "No",
                data.get("duplicate_of_url"),
                data.get("relevance_score"),
                "Yes" if data.get("priority_domain") else "No",
                data.get("search_backend"),
                data.get("search_title"),
                data.get("search_snippet"),
                data.get("search_score"),
                data.get("run_id"),
                data.get("notes"),
                data.get("storage_backend"),
                data.get("bucket_name"),
                data.get("object_key"),
                data.get("cloud_uri"),
                upload_status,
            ]
            _append_row(DOWNLOAD_LOG_PATH, "Download_Log", row)

        elif kind == "registry_row":
            _ensure_workbook(RAG_FRAMEWORK_PATH, {
                "Document_Registry":  DOCUMENT_REGISTRY_COLS,
                "Processing_Log":     PROCESSING_LOG_COLS,
                "Convergence_Summary": CONVERGENCE_SUMMARY_COLS,
                "Run_History":        RUN_HISTORY_COLS,
            })
            row = [
                data.get("doc_id"),
                data.get("document_name"),
                data.get("document_type"),
                data.get("category"),
                data.get("sub_category"),
                data.get("source"),
                data.get("source_url"),
                data.get("file_path"),
                data.get("file_size_mb"),
                data.get("date_acquired", _now()),
                data.get("processing_status", "Downloaded"),
                data.get("company_name"),
                data.get("content_fingerprint"),
                data.get("etag"),
                data.get("content_last_modified"),
                data.get("notes"),
                data.get("storage_backend"),
                data.get("bucket_name"),
                data.get("object_key"),
                data.get("cloud_uri"),
                data.get("upload_status", "Not Enabled"),
            ]
            _append_row(RAG_FRAMEWORK_PATH, "Document_Registry", row)

        elif kind == "processing_log":
            _ensure_workbook(RAG_FRAMEWORK_PATH, {
                "Document_Registry":  DOCUMENT_REGISTRY_COLS,
                "Processing_Log":     PROCESSING_LOG_COLS,
                "Convergence_Summary": CONVERGENCE_SUMMARY_COLS,
                "Run_History":        RUN_HISTORY_COLS,
            })
            row = [
                data.get("log_id"),
                data.get("doc_id"),
                data.get("document_name"),
                data.get("stage_id"),
                data.get("stage_name"),
                data.get("status"),
                data.get("start_time"),
                data.get("end_time"),
                data.get("records_processed"),
                data.get("error_message"),
                data.get("notes"),
            ]
            _append_row(RAG_FRAMEWORK_PATH, "Processing_Log", row)

        elif kind == "convergence_update":
            _upsert_convergence_row(data)

        elif kind == "run_summary":
            _ensure_workbook(RAG_FRAMEWORK_PATH, {
                "Document_Registry":  DOCUMENT_REGISTRY_COLS,
                "Processing_Log":     PROCESSING_LOG_COLS,
                "Convergence_Summary": CONVERGENCE_SUMMARY_COLS,
                "Run_History":        RUN_HISTORY_COLS,
            })
            row = [
                data.get("run_id"),
                data.get("run_number"),
                data.get("date", _now()),
                data.get("total_urls"),
                data.get("new_urls"),
                data.get("downloads_ok"),
                data.get("downloads_failed"),
                data.get("duplicates_skipped"),
                data.get("convergence_pct"),
                data.get("duration_minutes"),
                data.get("notes"),
            ]
            _append_row(RAG_FRAMEWORK_PATH, "Run_History", row)

        else:
            logger.warning("Unknown write queue item type: %s", kind)

    except Exception as e:
        logger.error("Excel writer error (type=%s): %s", kind, e)


def _writer_loop():
    while not _stop_event.is_set():
        try:
            item = _write_queue.get(timeout=1.0)
            if item is None:
                break
            _process_item(item)
            _write_queue.task_done()
        except queue.Empty:
            continue
        except Exception as e:
            logger.error("Writer loop error: %s", e)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def start_writer_thread():
    global _writer_thread
    _stop_event.clear()
    _writer_thread = threading.Thread(target=_writer_loop, daemon=True, name="excel-writer")
    _writer_thread.start()
    logger.info("Excel writer thread started")


def stop_writer_thread():
    _write_queue.put(None)
    if _writer_thread:
        _writer_thread.join(timeout=30)
    logger.info("Excel writer thread stopped")


def enqueue_download_row(result_dict: dict):
    _write_queue.put({"type": "download_row", "data": result_dict})


def enqueue_registry_row(result_dict: dict):
    _write_queue.put({"type": "registry_row", "data": result_dict})


def enqueue_processing_log(result_dict: dict):
    _write_queue.put({"type": "processing_log", "data": result_dict})


def enqueue_convergence_update(stats: dict):
    _write_queue.put({"type": "convergence_update", "data": stats})


def enqueue_run_summary(run_stats: dict):
    _write_queue.put({"type": "run_summary", "data": run_stats})


def write_convergence_report(summary: dict):
    """Write a standalone convergence report workbook (called at end of run)."""
    path = CONVERGENCE_REPORT_PATH
    path.parent.mkdir(parents=True, exist_ok=True)

    wb = Workbook()
    ws = wb.active
    ws.title = "Convergence_Summary"

    headers = ["Company_Name", "Total_Queries", "Converged_Queries",
               "All_Converged", "Last_Updated"]
    ws.append(headers)
    for i, _ in enumerate(headers, 1):
        cell = ws.cell(row=1, column=i)
        cell.fill = _header_fill()
        cell.font = _header_font()

    for company_data in summary.get("unconverged_list", []) + summary.get("converged_list", []):
        ws.append([
            company_data.get("company_name"),
            company_data.get("total_queries"),
            company_data.get("converged_queries"),
            "Yes" if company_data.get("all_converged") else "No",
            company_data.get("last_updated"),
        ])

    # Low-yield sheet
    ws2 = wb.create_sheet("Low_Yield_Queries")
    ly_headers = ["Company_Name", "Query_Text", "Yield_Ratio", "Run_Count"]
    ws2.append(ly_headers)
    for i, _ in enumerate(ly_headers, 1):
        cell = ws2.cell(row=1, column=i)
        cell.fill = _header_fill()
        cell.font = _header_font()
    for q in summary.get("low_yield_queries", []):
        ws2.append([q.get("company_name"), q.get("query_text"),
                    q.get("yield_ratio"), q.get("run_count")])

    wb.save(path)
    logger.info("Convergence report saved: %s", path)
