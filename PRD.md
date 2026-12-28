# Product Requirements & Architecture: ClinicalVault

## 1. Official Problem Statement (Dumroo Hackathon 2026 — Problem 3)
Build a pipeline that turns raw patient records into one clean, private dataset that researchers can query, and answer:
> **"How many patients aged 18 or over when they started metformin, with type 2 diabetes, had at least one HbA1c above 5.7% after their first metformin date?"**

### Exact Clinical Rules from Specification
- **Type 2 Diabetes:** Appears in `conditions.csv` as `"Diabetes"`, SNOMED code `44054006`. Count a diagnosis from any date.
- **First Metformin Date:** In `medications.csv`, match metformin rows (case-insensitive substring `'metformin'` in `DESCRIPTION` or RxNorm code) and take the earliest `START` calendar date per patient.
- **Age 18+ Rule:** Patient must be `>= 18` years old on their `first_metformin_date` (calculated from `BIRTHDATE` in `patients.csv` using calendar dates as written).
- **HbA1c Rule:** In `observations.csv`, match LOINC code `4548-4` with unit `%` and numeric `VALUE > 5.7`, taken on a **strictly later calendar day** (`obs_date > first_metformin_date`).
- **Four Input CSV Files:**
  - `patients.csv` (3,539 rows): `Id`, `BIRTHDATE`, `FIRST`, `LAST`, `ADDRESS`, `SSN`, `DRIVERS`, `PASSPORT`, etc.
  - `conditions.csv` (35,874 rows): `PATIENT`, `CODE`, `DESCRIPTION`, `START`, `STOP`
  - `medications.csv` (371,210 rows): `PATIENT`, `CODE`, `DESCRIPTION`, `START`, `STOP`
  - `observations.csv` (1,480,409 rows): `PATIENT`, `DATE`, `CODE`, `DESCRIPTION`, `VALUE`, `UNITS`

## 2. Core Requirements & Bonus Features
1. **Ingestion with Rejection Audit Log:** Load all 4 CSVs. Never silently drop rows—log every rejected row (reason, source file, raw snippet/row index) into a `rejection_log` table and summary report.
2. **Normalization:**
   - Standardize all dates/timestamps (`YYYY-MM-DDTHH:MM:SSZ` and `YYYY-MM-DD`) to `DATE` (`YYYY-MM-DD`).
   - Normalize drug descriptions to lowercase generic names (`metformin` for any metformin formulation).
   - Standardize units per lab test (enforce `%` for LOINC `4548-4`; reject invalid/non-numeric lab values or wrong units).
   - Deduplicate exact repeated rows and check foreign key integrity (`PATIENT` exists in `patients.csv`). Track and report exact row counts affected by each rule.
3. **Privacy & De-identification:**
   - Strip `FIRST`, `LAST`, `ADDRESS`, `SSN`, `DRIVERS`, `PASSPORT`, `MAIDEN`, `PREFIX`, `SUFFIX`, `BIRTHPLACE`, `LAT`, `LON`.
   - Replace real `Id` / `PATIENT` UUIDs with deterministic salted HMAC-SHA256 pseudonymous IDs (`ANON_<16-hex>`). Zero real identifiers may appear in clean tables or query outputs.
4. **Privacy-Safe Query API (Small-Cell Suppression):**
   - Allow researchers to query patient counts by diagnosis SNOMED code, drug name, or lab LOINC code + threshold without exposing row-level records.
   - **Rule of 10:** Refuse any query returning `< 10` patients (`HTTP 403 / PrivacyBlockedError: Small-cell suppression triggered (< 10 patients)`).
   - Include a written explanation in the 1-page report on **differencing / composition attacks** (how sequential queries like `N=105` and `N=104` isolate 1 individual, mitigated via query budget tracking and differential privacy noise).
5. **Break Your Own Pipeline (4 Automated Adverse Tests):**
   - Test 1: Lab result with wrong unit (e.g., LOINC `4548-4` with unit `mmol/mol` or `mg/dL` instead of `%`) -> Rejected & logged.
   - Test 2: Impossible date (e.g., `START` date in `2099-01-01` or `START < BIRTHDATE`) -> Rejected & logged.
   - Test 3: Orphan record for an unknown `PATIENT` ID -> Rejected & logged.
   - Test 4: Narrow spy query targeting a rare cohort (`< 10` patients) -> Blocked by Query API.
6. **Bonus Features (Included for Tie-Breaker Advantage):**
   - **Consistent Patient-Level Date Shifting:** Generate a deterministic per-patient random offset (`-180` to `+180` days derived from patient salt) applied identically across `BIRTHDATE`, `conditions`, `medications`, and `observations`. All relative intervals (`age >= 18` and `obs_date > first_metformin_date`) stay 100% invariant, proving the research answer never changes while exact calendar dates are protected.

## 3. Architecture & Deliverables
- `pipeline.py`: Memory-safe DuckDB/SQLite ETL engine (`--data-dir`, `--out-db`, `--shift-dates`, `--run-bad-tests`).
- `query_api.py`: FastAPI + standalone Python query interface enforcing `< 10` suppression and cohort analytics.
- `app.py`: Light-themed Streamlit Governance & Researcher Console (ETL metrics, rejection breakdown table, research question solver, interactive cohort builder, and 1-click "Break Pipeline" test suite).
- `README.md` & `ONE_PAGER.md`: One-command setup instructions, design decisions, differencing-attack mitigation write-up, and honest AI log.
