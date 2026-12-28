---
description: Build and verify ClinicalVault (ETL pipeline, privacy engine, query API, adverse tests, and light UI)
---

Read @PRD.md and follow all rules in @AGENTS.md strictly. Execute step-by-step:

1. **Create `requirements.txt`:** Include `duckdb`, `pandas`, `fastapi`, `uvicorn`, and `streamlit`.
2. **Create `pipeline.py`:**
   - Accept CLI args `--data-dir` (required), `--db-path` (default `clinical_clean.duckdb`), and `--shift-dates` (boolean flag, default True).
   - Use DuckDB to ingest `patients.csv`, `conditions.csv`, `medications.csv`, and `observations.csv` cleanly without blowing up 8 GB RAM.
   - Implement explicit validation & rejection logging (`rejections` table) for: missing required keys, unknown `PATIENT` foreign keys, malformed/future dates (`> 2026-12-31` or `< BIRTHDATE`), wrong units on HbA1c (`4548-4` != `%`), non-numeric values, and exact duplicate rows. Print a clear summary table of rows affected per rule.
   
   - Apply HMAC-SHA256 pseudonymization (`ANON_...`) and per-patient consistent date shifting, dropping all PII columns (`FIRST`, `LAST`, `ADDRESS`, `SSN`, `DRIVERS`, `PASSPORT`, etc.).
   - Implement `solve_research_question(db_path)` computing the exact count of Type 2 Diabetes (`44054006`) patients aged `>= 18` at `first_metformin_date` with at least one HbA1c (`4548-4`, `%`) `> 5.7` on `obs_date > first_metformin_date`.
   - Implement `run_adverse_input_tests()` creating temporary synthetic bad records (wrong lab unit, impossible date, unknown patient) and a narrow query (`< 10` patients), proving each is caught and logged.
3. **Create `query_api.py` & `app.py`:**
   - Build `query_api.py` with a clean `safe_patient_count(...)` function and FastAPI `/query` endpoint that strictly blocks any count `< 10` and never returns patient-level rows.
   - Build `app.py` (Streamlit, light `#FAFAFC` background, violet `#7C3AED` & teal `#0D9488` accents, zero emojis) with tabs for: (1) Pipeline Run & Data Cleaning Audit, (2) Primary Research Question Result (with & without date shifting proof), (3) Researcher Safe Query Console (test `< 10` suppression live), and (4) Adverse Input Stress Tests.
4. **Create `README.md` & `ONE_PAGER.md`:** Document the single-command run (`python pipeline.py --data-dir ./coherent-clinical-data-csv`), differencing-attack explanation, what was left out, and the AI log.
5. **Test with Synthetic Mini-Dataset:** Generate a small 25-patient test folder in `/tmp/sample_data` (gitignored) and run `python pipeline.py --data-dir /tmp/sample_data` to verify zero runtime bugs before running on the real 340 MB dataset.
