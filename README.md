# PayRecon | Self-Healing Payment Reconciliation Platform

PayRecon reconciles payments across three independent systems — **merchant orders**, **payment gateway events**, and **bank settlements** — detects discrepancies and data quality failures, automatically recovers missing or corrupted settlement files from a SHA-256 verified archive, and tracks every decision and recovery action in an auditable warehouse.

All inputs are synthetic. No external accounts, real customer data, or money movement are involved.

---

## V3 Architecture (Docker + PostgreSQL + Medallion)

Three isolated PostgreSQL 16 containers simulate independent enterprise systems plus a central Medallion warehouse:

```mermaid
flowchart LR
    M[(merchant-db :5433)] --> I[payrecon.ingest_bronze]
    G[(gateway-db :5434)] --> I
    B[bank_settlements.csv + manifest.json] --> V{SHA-256 check}
    V -->|Valid| I
    V -->|Missing / Corrupt| A[data/archive/<sha256>.csv]
    A -->|Verified restore| I
    I --> BR[warehouse-db :5435<br/>bronze.*]
    BR --> S[payrecon.bronze_to_silver<br/>incremental watermarks]
    S --> SV[silver.* + silver.quarantine]
    SV --> R[payrecon.reconcile<br/>SCD2 + selective worklist]
    R --> GL[gold.* star schema]
    I -.-> AU[audit.* runs, watermarks,<br/>recovery_log, history]
    S -.-> AU
    R -.-> AU
```

### Key engineering features in V3
- **Multi-database isolation:** Separate `merchant-db` (`5433`), `gateway-db` (`5434`), and `warehouse-db` (`5435`) containers with persistent Docker volumes and health checks ([compose.yaml](compose.yaml)).
- **Idempotent DDL:** All six PostgreSQL schema scripts (`sql/postgres/01_`–`06_`) can be safely re-run, including an in-place migration for `gold.dim_merchant` SCD Type 2.
- **Manifest + SHA-256 self-healing:** `generate_data` pins `data/generated/manifest.json` and stores a verified copy in `data/archive/<sha256>.csv`. If the inbox file is missing or tampered with, `ingest_bronze` rejects it, verifies and atomically restores the archived copy, and records both events in `audit.recovery_log` (persisted outside data transactions so logs survive rollbacks).
- **Incremental Silver & selective Gold processing:**
  - `payrecon.bronze_to_silver` tracks `bronze_id` watermarks per table in `audit.watermarks`, deduplicates only touched keys, and scopes `EVENT_CONFLICT` detection to newly ingested event IDs (`0` rejections on clean replay).
  - `payrecon.reconcile` builds a selective worklist from touched Silver rows, newly quarantined conflicts, expired `WAITING` deadlines, and bank-feed availability transitions. Pass `--full` to rebuild everything as a correctness baseline.
- **SCD Type 2 merchant dimension:** `gold.dim_merchant` tracks `valid_from`, `valid_to`, and `is_current` with a partial unique index (`uq_dim_merchant_current`), expiring changed rows and inserting new versions while keeping historical `gold.fact_reconciliation` rows pinned to their original `merchant_key` (even on `--full`).
- **Automated retry & advisory locking:** `payrecon.run_pipeline` guards concurrency with `pg_try_advisory_lock` and delegates transient ingestion failures to `payrecon.heal` (3 retries with exponential backoff).
- **Exact money math:** All monetary values are stored in integer paise (`BIGINT`). Expected net is `gross - fee - refund`, computed via stored generated columns in `gold.fact_reconciliation`.

---

## Quick Start (PayRecon V3)

### 1. Start infrastructure
```powershell
Copy-Item .env.example .env
# Edit .env with unique local passwords for MERCHANT_PASSWORD, GATEWAY_PASSWORD, WAREHOUSE_PASSWORD

docker compose up -d
docker compose ps
```

### 2. Install Python dependencies
```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-v3.txt
```

### 3. Apply PostgreSQL schemas (idempotent)
Using `psql` (or `docker exec -i <container> psql ...` if `psql` is not installed locally):
```powershell
Get-Content sql/postgres/01_merchant_schema.sql | docker exec -i payrecon-merchant psql -U merchant_user -d merchant_db -v ON_ERROR_STOP=1
Get-Content sql/postgres/02_gateway_schema.sql  | docker exec -i payrecon-gateway  psql -U gateway_user  -d gateway_db  -v ON_ERROR_STOP=1
foreach ($f in "03_bronze_schema.sql","04_silver_schema.sql","05_gold_schema.sql","06_audit_schema.sql") {
    Get-Content "sql/postgres/$f" | docker exec -i payrecon-warehouse psql -U warehouse_user -d reconciliation_db -v ON_ERROR_STOP=1
}
```

### 4. Generate synthetic data & run the pipeline
```powershell
.\.venv\Scripts\python.exe -m payrecon.generate_data --reset
.\.venv\Scripts\python.exe -m payrecon.run_pipeline
```

Run `payrecon.run_pipeline` a second time to verify idempotency (`0` writes, `0` rejections, `0` status changes, `0` transactions re-evaluated).

To force a full rebuild ignoring watermarks:
```powershell
.\.venv\Scripts\python.exe -m payrecon.run_pipeline --full
```

### 5. Live self-healing demo
Delete or modify 1 byte in `data\generated\bank_settlements.csv` and run:
```powershell
.\.venv\Scripts\python.exe -m payrecon.run_pipeline
```
`ingest_bronze` logs `REJECTED_INBOX_FILE` (`RETRY`) and `RESTORED_FROM_ARCHIVE` (`RECOVERED`) in `audit.recovery_log`, atomically restores the verified CSV from `data\archive\`, and reconciles cleanly.

### 6. Run V3 integration tests
> **Warning:** `tests/test_v3_postgres.py` resets the three databases to a 500-order fixture (`--orders 500 --seed 7 --reset`).

```powershell
$env:PAYRECON_TEST_PG = "1"
.\.venv\Scripts\python.exe -m unittest tests.test_v3_postgres -v
```

The test suite verifies end-to-end accuracy (all 11 generated statuses incl. `NO_ORDER`), zero-work idempotent replay, selective vs `--full` equivalence, checksum mismatch and missing-file archive recovery, SCD Type 2 history preservation, and single-row incremental reconciliation.

---

## Reconciliation Statuses

`gold.dim_reconciliation_status` defines 12 statuses evaluated in priority order:

| Status | Meaning | Category |
|---|---|---|
| `NO_ORDER` | Gateway or bank record without a merchant order | Review |
| `NO_GATEWAY` | Merchant order without gateway payment attempts | Review |
| `EVENT_CONFLICT` | Same `event_id` delivered with conflicting payload | Review (quarantined) |
| `MULTIPLE_CAPTURES` | More than one `CAPTURED` attempt for a transaction | Review |
| `GROSS_MISMATCH` | Gateway captured amount differs from order gross | Review |
| `REFUND_MISMATCH` | Merchant and gateway processed refund totals differ | Review |
| `MULTIPLE_SETTLEMENTS` | More than one bank settlement row for a transaction | Review |
| `WAITING` | Unsettled and still within `settlement_due_at` | Pending |
| `SOURCE_GAP` | Unsettled after deadline while latest bank feed load failed | Recoverable |
| `OVERDUE` | Unsettled after deadline with a healthy bank feed | Review |
| `NET_MISMATCH` | Bank net differs from `gross - fee - refund` | Review |
| `MATCHED` | All checks passed | Reconciled |

---

## Repository Layout

| Path | Purpose |
|---|---|
| `compose.yaml`, `.env.example` | Three-database PostgreSQL 16 Docker Compose stack |
| `sql/postgres/01_`–`06_*.sql` | Idempotent Merchant, Gateway, Bronze, Silver, Gold (SCD2), and Audit DDL |
| `payrecon/db.py` | Environment-backed `psycopg` connection helper |
| `payrecon/generate_data.py` | Synthetic data + `manifest.json` + archive generator (incl. `NO_ORDER`) |
| `payrecon/ingest_bronze.py` | Watermarked Bronze ingestion + SHA-256 verification & archive restore |
| `payrecon/bronze_to_silver.py` | Incremental typed Silver transforms, deduplication, and quarantine |
| `payrecon/reconcile.py` | SCD Type 2 `dim_merchant`, selective worklist, and Gold star-schema reconciliation |
| `payrecon/heal.py` | Exponential-backoff retry and recovery attribution |
| `payrecon/run_pipeline.py` | Advisory-locked end-to-end runner (`--full` supported) |
| `tests/test_v3_postgres.py` | End-to-end PostgreSQL V3 integration tests (`PAYRECON_TEST_PG=1`) |
| `tests/test_gateway.sql` | Transactional SQL validation script for `gateway-db` |
| `main.py`, `benchmark.py`, `sql/*.sql`, `tests/test_pipeline.py`, `tests/test_selective.py` | V2 SQLite offline prototype, benchmark, and unit tests |
| `.github/workflows/test.yml` | CI running both V2 SQLite matrix and V3 PostgreSQL integration tests |

---

## V2 Prototype (SQLite, Offline)

No Docker or third-party packages are required to run the original V2 local prototype:

```powershell
python main.py demo --out runs/demo
python main.py trace runs/demo TX-0000059
python main.py trace runs/demo TX-0000019
python -m unittest discover -s tests -v
python benchmark.py --rows 100000
```

See `examples/` for sample offline HTML reports, exception CSV exports, and benchmark outputs from seed 42 (`10,000`, `100,000`, and `1,000,000` transaction IDs).
