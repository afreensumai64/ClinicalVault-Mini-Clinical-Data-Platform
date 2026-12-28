# ClinicalVault

Privacy-first clinical ETL, de-identification, audit logging, and aggregate-only research query platform built for **Dumroo Hackathon 2026 (Problem 3: Mini Clinical Data Platform)**.

## Key Capabilities

- **Memory-Safe DuckDB ETL:** Processes `patients.csv`, `conditions.csv`, `medications.csv`, and `observations.csv` (~1.89M rows, ~340 MB) using DuckDB out-of-core/vectorized SQL without loading huge Python dictionaries into 8 GB RAM.
- **Explicit Rejection Audit Log:** Every invalid row is assigned exactly one rule code (`MISSING_KEY`, `UNKNOWN_PATIENT`, `MALFORMED_DATE`, `FUTURE_DATE`, `DATE_BEFORE_BIRTH`, `STOP_BEFORE_START`, `WRONG_UNIT`, `NON_NUMERIC_VALUE`, `IMPOSSIBLE_VALUE`, `EXACT_DUPLICATE`, `DUPLICATE_PATIENT_ID`) and logged in `rejections` (with `rejection_log` view alias). Guarantees exact conservation: `raw_rows == clean_rows + rejected_rows`.
- **De-identification & Date Shifting:** Drops direct PII columns (`FIRST`, `LAST`, `ADDRESS`, `SSN`, `DRIVERS`, `PASSPORT`, `MAIDEN`, `PREFIX`, `SUFFIX`, `BIRTHPLACE`, `LAT`, `LON`, `CITY`, `COUNTY`, `ZIP`, `FIPS`), replaces patient UUIDs with deterministic HMAC-SHA256 pseudonymous IDs (`ANON_<16-HEX>`), and applies a consistent per-patient offset (`-180` to `+180` days) across all tables.
- **Primary Research Question Solver:** Dynamically computes the exact count of Type 2 Diabetes (`44054006`) patients aged `>= 18` at `first_metformin_date` with at least one HbA1c (`4548-4`, `%`) `> 5.7` on `obs_date > first_metformin_date`, comparing unshifted vs. shifted dates to prove invariance.
- **Rule-of-10 Safe Query API:** FastAPI service and Python helper (`safe_patient_count`) enforce strict small-cell suppression (`< 10` patients returns `HTTP 403 / PrivacyBlockedError`), exposing zero row-level data.
- **Automated Adverse Tests:** Built-in 8-check stress suite testing wrong lab units, impossible dates, orphan patient foreign keys, non-numeric values, exact duplicates, zero-PII schema enforcement, `< 10` suppression, and clinical calculation accuracy.
- **Light-Mode Governance Console:** Clean Streamlit UI (`#FAFAFC` background, `#7C3AED` violet, `#F3E8FF` lilac, `#0D9488` teal).

## Quickstart

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Run the Full Pipeline (Single Command)

```bash
python pipeline.py --data-dir ./coherent-clinical-data-csv
```

Optional flags:

- `--db-path clinical_clean.duckdb` (output database path; `--out-db` alias also supported)
- `--shift-dates` / `--no-shift-dates` (default: enabled)
- `--max-date 2026-12-31` (upper bound for valid calendar dates)
- `--run-bad-tests` (run automated adverse input tests against an isolated synthetic dataset)

To preserve deterministic HMAC pseudonymization across separate pipeline runs, set the environment variable:

```bash
# PowerShell
$env:CLINICAL_VAULT_SECRET = "your-random-secret-key"

# Bash
export CLINICAL_VAULT_SECRET="your-random-secret-key"
```

When unset, an ephemeral cryptographically random key is generated per run so no secrets are hardcoded.

### 3. Run Adverse Input Stress Tests Only

```bash
python pipeline.py --run-bad-tests
```

### 4. Start the Privacy-Safe Query API

```bash
uvicorn query_api:app --reload --port 8000
```

Endpoints:

- `GET /health`
- `GET /metadata`
- `GET /catalog` (returns only codes/drugs/labs with `>= 10` patients)
- `GET /research-question`
- `GET /query` and `POST /query` (returns `HTTP 403` when count `< 10`)

### 5. Launch the Streamlit Console

```bash
streamlit run app.py
```

## Security & Data Hygiene

- Raw clinical CSVs (`data/`, `coherent-clinical-data-csv/`, `*.csv`) and generated databases (`*.duckdb`, `*.db`) are excluded in `.gitignore`.
- No hardcoded patient IDs, personal paths, or precomputed dataset answers exist in the repository.
- Rejection audit snippets mask raw patient UUIDs using SHA-256 prefixes so debugging does not leak raw identifiers.
- See [ONE_PAGER.md](ONE_PAGER.md) for the differencing-attack analysis, scope exclusions, and AI usage log.
