# georgia_ev_kb_builder

Phase 1 pipeline: URL discovery via Tavily Search, raw document downloading via httpx,
cloud upload to Backblaze B2, and metadata tracking in PostgreSQL.

Phase 2 (text extraction, chunking, embedding, RAG) is a separate repository.

---

## Setup

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Generate companies.json (Step 0 — run once)

```bash
python scripts/generate_companies_json.py
```

Expected output:
```
Total companies: 205
EV Yes (priority 1): 42
Indirect (priority 2): 76
No/General (priority 3): 87
Query families assigned: confirmed
```

### 3. Create a Tavily API key

Sign up at https://tavily.com and create an API key.

### 4. Create a Backblaze B2 bucket

1. Log in to https://www.backblaze.com
2. Create a new bucket (private, not public)
3. Create an application key scoped to that bucket only
4. Note the bucket name, endpoint URL, region, key ID, and application key

### 5. Create a PostgreSQL database

Choose one of:
- Aiven Postgres free tier — https://aiven.io
- Supabase Postgres free tier — https://supabase.com
- Neon Postgres free tier — https://neon.tech
- Local PostgreSQL

If DATABASE_URL is not set, the pipeline uses SQLite automatically as a local fallback.

### 6. Configure environment

```bash
cp .env.example .env
```

Edit `.env` and fill in:

```
TAVILY_API_KEY=tvly-your-api-key
DATABASE_URL=postgresql://USER:PASSWORD@HOST:5432/DBNAME
B2_BUCKET_NAME=your-bucket-name
B2_ENDPOINT_URL=https://s3.REGION.backblazeb2.com
B2_REGION=us-west-004
B2_ACCESS_KEY_ID=your_key_id
B2_SECRET_ACCESS_KEY=your_application_key
```

---

## Running the pipeline

### Verify storage

```bash
python main.py --mode verify-storage
```

Uploads a tiny test object, reads it back, deletes it. Confirms B2 is working.

### Pilot run (10 companies)

```bash
python main.py --mode pilot
```

### Full run (all 205 companies)

```bash
python main.py --mode full
```

### Resume after interruption

```bash
python main.py --mode resume
```

### Single company

```bash
python main.py --mode single-company --company "Kia Georgia"
```

### Retry failed downloads only

```bash
python main.py --mode retry-only
```

### Check convergence (no search, no download)

```bash
python main.py --mode convergence-check
```

### Export metadata to DuckDB (analytics only)

```bash
python main.py --mode export-duckdb
```

### Retrieve a raw document from B2

```bash
python main.py --mode retrieve-doc --doc-id DOC_001 --target-path /tmp/doc.pdf
python main.py --mode retrieve-doc --object-key georgia_ev/raw/pdf/DOC_001_... --target-path /tmp/doc.pdf
```

---

## Outputs

| File | Description |
|------|-------------|
| `outputs/download_log.xlsx` | Per-URL download log with status, fingerprint, cloud URI |
| `outputs/RAG_Framework_Live.xlsx` | Document registry, processing log, convergence summary, run history |
| `outputs/convergence_report.xlsx` | Per-company and per-query convergence state |
| `data/raw/` | Downloaded raw files (html, pdf, json, csv, xlsx, docx) |
| `data/metadata/url_registry.db` | SQLite fallback (when DATABASE_URL not set) |
| `data/metadata/analytics.duckdb` | Optional read-only analytics export |

---

## Architecture

```
main.py
  ├── src/searcher.py      URL discovery via Tavily Search
  ├── src/downloader.py    Raw file download via httpx
  ├── src/storage.py       Backblaze B2 upload/verify
  ├── src/tracker.py       PostgreSQL/SQLite metadata operations
  ├── src/framework_updater.py  Thread-safe Excel writer
  ├── src/db.py            DB connection + idempotent migrations
  └── src/extractor.py     Stubs only (Phase 2)
```

### Key design rules

- **No seed URLs.** Only company query families from companies.json are used.
- **No scraping.** Tavily Search discovers URLs; httpx downloads them.
- **One download per URL.** Deduplication via content fingerprint (SHA256).
- **Temporal expansion** applies only to families 3, 6, 7, 8 (9 variants each).
  Yearless runs first; if it returns 0 new URLs, the remaining 8 variants are skipped.
- **Single Excel writer thread.** All Excel writes go through one queue.
- **Idempotent migrations.** Safe to restart the pipeline at any time.
- **Phase 2 is separate.** `src/extractor.py` contains stubs only.

---

## Query families

| Family | Type | Temporal expansion |
|--------|------|--------------------|
| 1 | Identity | No |
| 2 | Temporal identity | No (already temporal) |
| 3 | Investment & financial | Yes (9 variants) |
| 4 | Supply chain relationships | No |
| 5 | EV & battery specific | No |
| 6 | Documents & regulatory | Yes (9 variants) |
| 7 | Economic development | Yes (9 variants) |
| 8 | News & media | Yes (9 variants) |

Assignment by EV relevance:
- **Yes** → families 1, 2, 3, 4, 5, 6, 7, 8
- **Indirect** → families 1, 2, 3, 4, 6, 7
- **No/General** → families 1, 3, 7

---

## Convergence

A query converges when it returns 0 new URLs in 2 consecutive runs and the minimum
run gap has elapsed (7 days for converged queries, 1 day for unconverged).

A company converges when all its assigned queries are individually converged.

Project convergence = converged companies / total companies × 100.

Re-run is recommended until project convergence ≥ 95%.
