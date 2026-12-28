# ClinicalVault — One-Page Technical & Privacy Brief

**Track:** Dumroo Hackathon 2026 — Problem 3 (Healthcare: Mini Clinical Data Platform)

## 1. Objective & Research Question

ClinicalVault transforms raw synthetic clinical CSV exports (`patients.csv`, `conditions.csv`, `medications.csv`, `observations.csv`) into a single de-identified, audited DuckDB database and answers:

> "How many patients aged 18 or over when they started metformin, with type 2 diabetes, had at least one HbA1c above 5.7% after their first metformin date?"

Exact rule implementation:
- **Type 2 Diabetes:** `conditions.csv` SNOMED code `44054006` (any date).
- **First Metformin Date:** Earliest `START` calendar date in `medications.csv` where `DESCRIPTION` contains `'metformin'` (case-insensitive; normalized to `'metformin'`).
- **Age 18+:** `first_metformin_date >= (BIRTHDATE + INTERVAL 18 YEAR)::DATE`.
- **HbA1c > 5.7%:** `observations.csv` LOINC `4548-4`, unit strictly `%`, finite numeric `VALUE > 5.7`, and strictly later calendar day (`obs_date > first_metformin_date`).

## 2. Architecture & 8 GB RAM Strategy

- **Vectorized SQL Engine:** DuckDB reads CSVs with `all_varchar=true` and `memory_limit='2GB'`, running validation, deduplication, foreign-key checks, normalization, and joins directly in columnar SQL.
- **Minimal Python Footprint:** Only the compact `patient_map` table (one row per valid patient) touches Python to compute domain-separated HMAC-SHA256 tokens (`ANON_<16-HEX>`) and deterministic per-patient date shifts (`-180` to `+180` days).
- **Conservation Accounting:** Every input row enters either its `clean_*` table or exactly one rule bucket in `rejections`, enforcing `raw_rows == clean_rows + rejected_rows` on every file.
- **Date-Shift Invariance:** The pipeline computes the primary research question on both unshifted staging tables and shifted clean tables inside the same transaction, recording only aggregate integers to prove `delta == 0` while dropping raw dates immediately.

## 3. Privacy Safeguards & Differencing-Attack Analysis

### Safeguards Implemented
1. **Direct PII Removal:** Drops `FIRST`, `LAST`, `ADDRESS`, `SSN`, `DRIVERS`, `PASSPORT`, `MAIDEN`, `PREFIX`, `SUFFIX`, `BIRTHPLACE`, `LAT`, `LON`, `CITY`, `COUNTY`, `ZIP`, `FIPS`, `PHONE`, and `EMAIL` on ingest. Automated schema verification fails the pipeline if any forbidden column remains.
2. **Pseudonymization & Redacted Logs:** Replaces raw UUIDs with salted HMAC-SHA256 tokens and masks patient IDs inside `rejections.raw_snippet`.
3. **Rule-of-10 Small-Cell Suppression:** `query_api.safe_patient_count` and `/query` return `HTTP 403 / PrivacyBlockedError` for any count strictly `< 10` (suppressing both `1..9` and `0` to prevent absence-inference leaks). Even dropdown catalog endpoints (`/catalog`) filter out codes with `< 10` patients.
4. **Aggregate-Only Surface:** No endpoint exposes row-level observations or pseudonymous IDs.

### Why Rule of 10 Alone Is Not Enough: Differencing / Composition Attacks
A malicious researcher can bypass static `< 10` suppression using two overlapping queries:
1. Query A: *Patients with T2D and HbA1c > 5.7% in state MA* -> returns **`N = 105`** (allowed).
2. Query B: *Same cohort, excluding patients aged 42 born in a specific subgroup* -> returns **`N = 104`** (allowed).
3. Subtraction: `105 - 104 = 1`. The attacker isolates a single individual's exact clinical attribute without ever triggering `< 10` suppression.

### Mitigation Strategy
- **Query Privacy Budget:** Assign each authenticated researcher a bounded privacy budget and track overlapping filter fingerprints across sessions (ClinicalVault currently tracks session query counts and surfaces a differencing notice starting at query 3).
- **Differential Privacy Noise:** Add calibrated Laplace or Gaussian noise proportional to query sensitivity (with formal `epsilon`-DP accounting) so subtracting two consecutive responses cannot yield exact single-person deltas.
- **Query Rounding & Rate Limiting:** Round outputs to fixed buckets (e.g., nearest 5) and enforce per-account cooldowns and audit review for suspiciously similar sequential predicates.
- **Static Pre-Aggregation:** For untrusted public portals, expose only precomputed, jointly suppressed contingency tables instead of arbitrary ad-hoc SQL predicates.

## 4. What Was Deliberately Left Out

- **Production Auth / RBAC / SSO:** Out of scope for the 3-hour prototype; queries run locally against a read-only DuckDB file.
- **Persistent Differential Privacy Budget Store:** Implemented as a session notice and written mitigation design rather than a full Rényi-DP accountant backed by Postgres/Redis.
- **Multi-User Concurrency & Cloud Object Storage:** DuckDB excels at single-node analytical workloads; multi-tenant deployments would export clean tables to Parquet on S3/GCS with a distributed engine.
- **Leap-Day Boundary Normalization Note:** On an exact 18th-birthday metformin start spanning a leap year, shifting both dates by a fixed day count can differ from `INTERVAL 18 YEAR` by at most 1 day; the pipeline explicitly prints `unshifted_count`, `shifted_count`, and `delta` rather than hiding any edge case.
- **Automated Unit Conversion for Non-`%` HbA1c:** Per clinical specification, HbA1c values with wrong units (e.g., `mmol/mol`, `mg/dL`) are rejected and logged rather than heuristically converted, preserving audit purity.

## 5. AI Usage Log

- **Development Assistant:** Used Google Antigravity to scaffold `pipeline.py`, `query_api.py`, `app.py`, `requirements.txt`, `README.md`, and `ONE_PAGER.md` from `PRD.md` and `AGENTS.md`.
- **Verification Discipline:** Synthetic 25-patient mini-dataset and 8 automated adverse stress tests (`ADV-01` through `ADV-08`) verify exact clinical math, rejection rule counts, zero-PII schema compliance, date-shift invariance, and Rule-of-10 suppression end-to-end before running against the full 340 MB dataset.
- **Data Privacy During AI Use:** No raw patient CSV files or real patient identifiers were sent to any external service during development.
