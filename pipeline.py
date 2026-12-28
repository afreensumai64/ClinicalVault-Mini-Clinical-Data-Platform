"""
ClinicalVault ETL, De-identification, and Audit Pipeline.

Processes raw clinical CSV datasets (patients, conditions, medications, observations)
inside DuckDB with low memory overhead (< 500 MB target for ~1.9M rows), logs every
rejected row with an explicit rule code, applies HMAC-SHA256 pseudonymization and
optional consistent patient-level date shifting, and answers the primary research
question without hardcoding paths or patient identifiers.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import hmac
import os
import re
import secrets
import sys
import tempfile
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

try:
    import psutil
except ImportError:
    psutil = None


DEFAULT_DB_PATH = "clinical_clean.duckdb"
DEFAULT_MAX_DATE = "2026-12-31"
MIN_CELL_SIZE = 10

DIABETES_SNOMED = "44054006"
HBA1C_LOINC = "4548-4"
HBA1C_UNIT = "%"
HBA1C_THRESHOLD = 5.7
HBA1C_MIN_PLAUSIBLE = 0.0
HBA1C_MAX_PLAUSIBLE = 30.0

FORBIDDEN_PII_COLUMNS = {
    "id",
    "first",
    "last",
    "maiden",
    "prefix",
    "suffix",
    "address",
    "ssn",
    "drivers",
    "passport",
    "birthplace",
    "lat",
    "lon",
    "city",
    "county",
    "zip",
    "fips",
    "phone",
    "email",
    "patient",
}

DATE_REGEX_EXACT = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
DATE_REGEX_ISO = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?(Z|[+-][0-9]{2}:?[0-9]{2})?$"


def _current_rss_mb() -> float:
    if psutil is None:
        return 0.0
    try:
        return round(psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024), 1)
    except Exception:
        return 0.0


def _resolve_secret_key(explicit_secret: str | None = None) -> bytes:
    """Resolve HMAC key from explicit arg, env var, or ephemeral CSPRNG bytes."""
    raw = explicit_secret or os.environ.get("CLINICAL_VAULT_SECRET")
    if raw:
        return raw.encode("utf-8")
    return secrets.token_bytes(32)


def _derive_patient_token(secret_key: bytes, raw_patient_id: str, shift_dates: bool) -> tuple[str, int]:
    """Return deterministic (ANON_<16-HEX>, date_shift_days in [-180, 180])."""
    digest = hmac.new(secret_key, raw_patient_id.encode("utf-8"), hashlib.sha256).digest()
    anon_id = f"ANON_{digest[:8].hex().upper()}"
    if not shift_dates:
        return anon_id, 0
    shift_digest = hmac.new(
        secret_key,
        f"date-shift:{raw_patient_id}".encode("utf-8"),
        hashlib.sha256,
    ).digest()
    offset = (int.from_bytes(shift_digest[:4], "big") % 361) - 180
    return anon_id, offset


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _load_raw_csv(con: duckdb.DuckDBPyConnection, table_name: str, csv_path: Path) -> list[str]:
    """Load CSV with all_varchar=true so malformed rows are never silently dropped."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Required input CSV not found: {csv_path}")

    path_sql = _quote_literal(str(csv_path.resolve()).replace("\\", "/"))
    read_options = (
        "all_varchar=true, header=true, null_padding=true, "
        "ignore_errors=false, sample_size=-1"
    )
    try:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {table_name} AS "
            f"SELECT row_number() OVER () + 1 AS __source_row, * "
            f"FROM read_csv({path_sql}, {read_options}, strict_mode=false)"
        )
    except duckdb.BinderException:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {table_name} AS "
            f"SELECT row_number() OVER () + 1 AS __source_row, * "
            f"FROM read_csv({path_sql}, {read_options})"
        )

    cols = [row[0] for row in con.execute(f"DESCRIBE {table_name}").fetchall()]
    return [c for c in cols if c != "__source_row"]


def _col_expr(available_cols: list[str], target_name: str, fallback: str = "NULL::VARCHAR") -> str:
    """Case-insensitive column lookup returning safe trimmed VARCHAR SQL expression."""
    lookup = {c.strip().lower(): c for c in available_cols}
    actual = lookup.get(target_name.lower())
    if actual is None:
        return fallback
    return f"NULLIF(TRIM(CAST({_quote_ident(actual)} AS VARCHAR)), '')"


def _parse_date_sql(expr: str) -> str:
    """Parse YYYY-MM-DD or ISO-8601 timestamps into calendar DATE without guessing."""
    return (
        f"CASE "
        f"WHEN {expr} IS NULL THEN NULL "
        f"WHEN regexp_matches({expr}, '{DATE_REGEX_EXACT}') THEN TRY_CAST({expr} AS DATE) "
        f"WHEN regexp_matches({expr}, '{DATE_REGEX_ISO}') THEN TRY_CAST(SUBSTR({expr}, 1, 10) AS DATE) "
        f"ELSE NULL "
        f"END"
    )


def _parse_double_sql(expr: str) -> str:
    """Parse finite floating-point value from text expression."""
    return (
        f"CASE "
        f"WHEN {expr} IS NULL THEN NULL "
        f"WHEN TRY_CAST({expr} AS DOUBLE) IS NOT NULL "
        f" AND NOT isnan(TRY_CAST({expr} AS DOUBLE)) "
        f" AND NOT isinf(TRY_CAST({expr} AS DOUBLE)) "
        f"THEN TRY_CAST({expr} AS DOUBLE) "
        f"ELSE NULL "
        f"END"
    )


def _masked_id_sql(expr: str) -> str:
    """Mask raw patient IDs inside rejection audit snippets so no UUIDs leak."""
    return (
        f"CASE WHEN {expr} IS NULL THEN '<missing>' "
        f"ELSE 'REDACTED_' || SUBSTR(sha256({expr}), 1, 8) END"
    )


def _normalize_drug_sql(desc_expr: str) -> str:
    """Normalize drug descriptions to lowercase generic name (explicitly metformin)."""
    return (
        f"CASE "
        f"WHEN {desc_expr} IS NULL THEN 'unknown' "
        f"WHEN LOWER({desc_expr}) LIKE '%metformin%' THEN 'metformin' "
        f"ELSE LOWER(TRIM(regexp_replace(regexp_replace({desc_expr}, '\\s+[0-9]+(\\.[0-9]+)?\\s*(mg|mcg|g|ml|unit|units|%).*$', '', 'i'), '\\s+', ' ', 'g'))) "
        f"END"
    )


def _compute_rq_sql(
    con: duckdb.DuckDBPyConnection,
    patients_tbl: str,
    conditions_tbl: str,
    medications_tbl: str,
    observations_tbl: str,
    id_col: str,
    birthdate_col: str,
    cond_code_col: str,
    med_drug_col: str,
    med_desc_col: str,
    med_start_col: str,
    obs_date_col: str,
    obs_code_col: str,
    obs_val_col: str,
    obs_unit_col: str,
) -> dict[str, int]:
    """Compute primary research question metrics directly in DuckDB SQL."""
    row = con.execute(
        f"""
        WITH t2d AS (
            SELECT DISTINCT {id_col} AS pid
            FROM {conditions_tbl}
            WHERE {cond_code_col} = '{DIABETES_SNOMED}'
        ),
        first_met AS (
            SELECT {id_col} AS pid, MIN({med_start_col}) AS first_metformin_date
            FROM {medications_tbl}
            WHERE {med_drug_col} = 'metformin'
               OR LOWER(COALESCE({med_desc_col}, '')) LIKE '%metformin%'
            GROUP BY {id_col}
        ),
        cohort AS (
            SELECT p.{id_col} AS pid, fm.first_metformin_date
            FROM {patients_tbl} p
            INNER JOIN t2d d ON p.{id_col} = d.pid
            INNER JOIN first_met fm ON p.{id_col} = fm.pid
            WHERE fm.first_metformin_date >= (p.{birthdate_col} + INTERVAL 18 YEAR)::DATE
        ),
        high_hba1c AS (
            SELECT DISTINCT o.{id_col} AS pid
            FROM {observations_tbl} o
            INNER JOIN cohort c ON o.{id_col} = c.pid
            WHERE o.{obs_code_col} = '{HBA1C_LOINC}'
              AND o.{obs_unit_col} = '{HBA1C_UNIT}'
              AND o.{obs_val_col} > {HBA1C_THRESHOLD}
              AND o.{obs_date_col} > c.first_metformin_date
        )
        SELECT
            (SELECT COUNT(*) FROM t2d) AS diabetes_patients,
            (SELECT COUNT(*) FROM first_met) AS metformin_patients,
            (SELECT COUNT(*) FROM cohort) AS adult_t2d_metformin,
            (SELECT COUNT(*) FROM high_hba1c) AS answer_count
        """
    ).fetchone()
    return {
        "diabetes_patients": int(row[0]),
        "metformin_patients": int(row[1]),
        "adult_diabetes_metformin_patients": int(row[2]),
        "answer_count": int(row[3]),
    }


def _init_db_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("DROP VIEW IF EXISTS rejection_log")
    con.execute("DROP TABLE IF EXISTS rejections")
    con.execute("DROP TABLE IF EXISTS rejection_summary")
    con.execute("DROP TABLE IF EXISTS pipeline_metadata")
    con.execute("DROP TABLE IF EXISTS clean_observations")
    con.execute("DROP TABLE IF EXISTS clean_medications")
    con.execute("DROP TABLE IF EXISTS clean_conditions")
    con.execute("DROP TABLE IF EXISTS clean_patients")

    con.execute(
        """
        CREATE TABLE rejections (
            id BIGINT,
            source_file VARCHAR,
            source_row BIGINT,
            rule_code VARCHAR,
            reason VARCHAR,
            raw_snippet VARCHAR,
            logged_at TIMESTAMP
        )
        """
    )
    con.execute("CREATE VIEW rejection_log AS SELECT * FROM rejections")


def _append_rejections(con: duckdb.DuckDBPyConnection, select_sql: str, logged_at_sql: str) -> None:
    next_id = con.execute("SELECT COALESCE(MAX(id), 0) FROM rejections").fetchone()[0]
    con.execute(
        f"""
        INSERT INTO rejections (id, source_file, source_row, rule_code, reason, raw_snippet, logged_at)
        SELECT
            {next_id} + row_number() OVER (),
            source_file,
            source_row,
            rule_code,
            reason,
            SUBSTR(raw_snippet, 1, 240),
            {logged_at_sql}
        FROM ({select_sql})
        """
    )


def _verify_no_pii_columns(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Assert no forbidden PII columns exist in any clean_* table."""
    leaked: list[str] = []
    for table in ("clean_patients", "clean_conditions", "clean_medications", "clean_observations"):
        cols = [r[0].lower() for r in con.execute(f"DESCRIBE {table}").fetchall()]
        for col in cols:
            if col in FORBIDDEN_PII_COLUMNS:
                leaked.append(f"{table}.{col}")
    if leaked:
        raise RuntimeError(f"PII column check failed; forbidden columns present: {leaked}")
    return leaked


def run_pipeline(
    data_dir: str | Path,
    db_path: str | Path = DEFAULT_DB_PATH,
    shift_dates: bool = True,
    max_date: str = DEFAULT_MAX_DATE,
    secret_key: str | None = None,
    verbose: bool = True,
) -> dict[str, Any]:
    """Execute the full ETL, validation, pseudonymization, and audit pipeline."""
    t0 = time.perf_counter()
    data_path = Path(data_dir)
    out_db_path = Path(db_path)

    if not data_path.exists() or not data_path.is_dir():
        raise FileNotFoundError(f"Input data directory does not exist: {data_path}")

    # Validate max_date strictly
    date.fromisoformat(max_date)

    # Remove stale DB file so schema/data reflect strictly the current run
    out_db_path.parent.mkdir(parents=True, exist_ok=True)
    if out_db_path.exists():
        out_db_path.unlink()
    wal_path = Path(f"{out_db_path}.wal")
    if wal_path.exists():
        wal_path.unlink()

    hmac_key = _resolve_secret_key(secret_key)
    executed_at = datetime.now(timezone.utc).replace(tzinfo=None)
    logged_at_sql = _quote_literal(executed_at.isoformat(sep=" ")) + "::TIMESTAMP"
    max_date_sql = f"DATE {_quote_literal(max_date)}"

    con = duckdb.connect(str(out_db_path))
    try:
        con.execute("SET memory_limit = '2GB'")
        con.execute("SET preserve_insertion_order = false")
        _init_db_schema(con)

        # ------------------------------------------------------------------
        # 1. PATIENTS
        # ------------------------------------------------------------------
        pat_cols = _load_raw_csv(con, "raw_patients", data_path / "patients.csv")
        pat_id = _col_expr(pat_cols, "Id")
        pat_bdate_raw = _col_expr(pat_cols, "BIRTHDATE")
        pat_ddate_raw = _col_expr(pat_cols, "DEATHDATE")
        pat_gender = _col_expr(pat_cols, "GENDER")
        pat_race = _col_expr(pat_cols, "RACE")
        pat_eth = _col_expr(pat_cols, "ETHNICITY")
        pat_state = _col_expr(pat_cols, "STATE")

        # Keep track of any columns dropped explicitly for audit reporting
        dropped_pii_cols = sorted(
            {c.upper() for c in pat_cols if c.strip().lower() in FORBIDDEN_PII_COLUMNS}
        )

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE stg_patients AS
            WITH parsed AS (
                SELECT
                    __source_row AS source_row,
                    {pat_id} AS raw_id,
                    {pat_bdate_raw} AS bdate_raw,
                    {pat_ddate_raw} AS ddate_raw,
                    {_parse_date_sql(pat_bdate_raw)} AS birthdate,
                    {_parse_date_sql(pat_ddate_raw)} AS deathdate,
                    {pat_gender} AS gender,
                    {pat_race} AS race,
                    {pat_eth} AS ethnicity,
                    {pat_state} AS state
                FROM raw_patients
            ),
            flagged AS (
                SELECT
                    *,
                    CASE
                        WHEN raw_id IS NULL OR bdate_raw IS NULL THEN 'MISSING_KEY'
                        WHEN birthdate IS NULL THEN 'MALFORMED_DATE'
                        WHEN ddate_raw IS NOT NULL AND deathdate IS NULL THEN 'MALFORMED_DATE'
                        WHEN birthdate > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN deathdate IS NOT NULL AND deathdate > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN deathdate IS NOT NULL AND deathdate < birthdate THEN 'IMPOSSIBLE_DATE'
                        ELSE NULL
                    END AS base_rule
                FROM parsed
            ),
            deduped AS (
                SELECT
                    *,
                    CASE
                        WHEN base_rule IS NULL THEN
                            row_number() OVER (
                                PARTITION BY raw_id, birthdate, deathdate, gender, race, ethnicity, state
                                ORDER BY source_row
                            )
                        ELSE 1
                    END AS exact_rn
                FROM flagged
            ),
            id_deduped AS (
                SELECT
                    *,
                    CASE
                        WHEN base_rule IS NULL AND exact_rn = 1 THEN
                            row_number() OVER (
                                PARTITION BY raw_id
                                ORDER BY source_row
                            )
                        ELSE 1
                    END AS id_rn
                FROM deduped
            )
            SELECT
                source_row,
                raw_id,
                bdate_raw,
                ddate_raw,
                birthdate,
                deathdate,
                gender,
                race,
                ethnicity,
                state,
                CASE
                    WHEN base_rule IS NOT NULL THEN base_rule
                    WHEN exact_rn > 1 THEN 'EXACT_DUPLICATE'
                    WHEN id_rn > 1 THEN 'DUPLICATE_PATIENT_ID'
                    ELSE NULL
                END AS reject_rule
            FROM id_deduped
            """
        )

        _append_rejections(
            con,
            f"""
            SELECT
                'patients.csv' AS source_file,
                source_row,
                reject_rule AS rule_code,
                CASE reject_rule
                    WHEN 'MISSING_KEY' THEN 'Missing required patient Id or BIRTHDATE'
                    WHEN 'MALFORMED_DATE' THEN 'Unparseable BIRTHDATE or DEATHDATE'
                    WHEN 'FUTURE_DATE' THEN 'BIRTHDATE or DEATHDATE exceeds ' || '{max_date}'
                    WHEN 'IMPOSSIBLE_DATE' THEN 'DEATHDATE occurs before BIRTHDATE'
                    WHEN 'EXACT_DUPLICATE' THEN 'Exact duplicate patient record'
                    WHEN 'DUPLICATE_PATIENT_ID' THEN 'Duplicate patient Id with conflicting attributes'
                END AS reason,
                'patient=' || {_masked_id_sql('raw_id')}
                    || ',birthdate=' || COALESCE(bdate_raw, '<null>')
                    || ',deathdate=' || COALESCE(ddate_raw, '<null>') AS raw_snippet
            FROM stg_patients
            WHERE reject_rule IS NOT NULL
            """,
            logged_at_sql,
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE valid_patients_raw AS
            SELECT raw_id, birthdate, deathdate, gender, race, ethnicity, state
            FROM stg_patients
            WHERE reject_rule IS NULL
            """
        )

        # Build HMAC-SHA256 pseudonym + per-patient date shift map (tiny table: ~3.5k rows)
        valid_ids = [r[0] for r in con.execute("SELECT raw_id FROM valid_patients_raw").fetchall()]
        map_rows = [
            (raw_pid, *(_derive_patient_token(hmac_key, raw_pid, shift_dates)))
            for raw_pid in valid_ids
        ]
        map_df = pd.DataFrame(map_rows, columns=["raw_id", "anon_id", "date_shift_days"])
        if map_df.empty:
            con.execute(
                "CREATE OR REPLACE TEMP TABLE patient_map (raw_id VARCHAR, anon_id VARCHAR, date_shift_days INTEGER)"
            )
        else:
            con.register("_patient_map_df", map_df)
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE patient_map AS
                SELECT
                    CAST(raw_id AS VARCHAR) AS raw_id,
                    CAST(anon_id AS VARCHAR) AS anon_id,
                    CAST(date_shift_days AS INTEGER) AS date_shift_days
                FROM _patient_map_df
                """
            )
            con.unregister("_patient_map_df")

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE patient_lookup AS
            SELECT
                vp.raw_id,
                pm.anon_id,
                vp.birthdate AS raw_birthdate,
                pm.date_shift_days
            FROM valid_patients_raw vp
            INNER JOIN patient_map pm ON vp.raw_id = pm.raw_id
            """
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE unshifted_patients AS
            SELECT
                pm.anon_id,
                vp.birthdate,
                vp.deathdate,
                vp.gender,
                vp.race,
                vp.ethnicity,
                vp.state
            FROM valid_patients_raw vp
            INNER JOIN patient_map pm ON vp.raw_id = pm.raw_id
            """
        )

        con.execute(
            """
            CREATE TABLE clean_patients AS
            SELECT
                pm.anon_id,
                (vp.birthdate + to_days(pm.date_shift_days))::DATE AS birthdate,
                CASE
                    WHEN vp.deathdate IS NOT NULL
                    THEN (vp.deathdate + to_days(pm.date_shift_days))::DATE
                    ELSE NULL
                END AS deathdate,
                vp.gender,
                vp.race,
                vp.ethnicity,
                vp.state
            FROM valid_patients_raw vp
            INNER JOIN patient_map pm ON vp.raw_id = pm.raw_id
            """
        )

        pat_raw_count = con.execute("SELECT COUNT(*) FROM raw_patients").fetchone()[0]
        pat_clean_count = con.execute("SELECT COUNT(*) FROM clean_patients").fetchone()[0]
        pat_rej_count = con.execute("SELECT COUNT(*) FROM rejections WHERE source_file = 'patients.csv'").fetchone()[0]
        con.execute("DROP TABLE IF EXISTS stg_patients")
        con.execute("DROP TABLE IF EXISTS raw_patients")
        con.execute("DROP TABLE IF EXISTS valid_patients_raw")

        # ------------------------------------------------------------------
        # 2. CONDITIONS
        # ------------------------------------------------------------------
        cond_cols = _load_raw_csv(con, "raw_conditions", data_path / "conditions.csv")
        c_pat = _col_expr(cond_cols, "PATIENT")
        c_code = _col_expr(cond_cols, "CODE")
        c_desc = _col_expr(cond_cols, "DESCRIPTION")
        c_start_raw = _col_expr(cond_cols, "START")
        c_stop_raw = _col_expr(cond_cols, "STOP")

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE stg_conditions AS
            WITH parsed AS (
                SELECT
                    r.__source_row AS source_row,
                    {c_pat} AS raw_patient,
                    {c_code} AS code,
                    {c_desc} AS description,
                    {c_start_raw} AS start_raw,
                    {c_stop_raw} AS stop_raw,
                    {_parse_date_sql(c_start_raw)} AS start_date,
                    {_parse_date_sql(c_stop_raw)} AS stop_date,
                    pl.anon_id,
                    pl.raw_birthdate,
                    pl.date_shift_days
                FROM raw_conditions r
                LEFT JOIN patient_lookup pl ON {c_pat} = pl.raw_id
            ),
            flagged AS (
                SELECT
                    *,
                    CASE
                        WHEN raw_patient IS NULL OR code IS NULL OR start_raw IS NULL THEN 'MISSING_KEY'
                        WHEN anon_id IS NULL THEN 'UNKNOWN_PATIENT'
                        WHEN start_date IS NULL THEN 'MALFORMED_DATE'
                        WHEN stop_raw IS NOT NULL AND stop_date IS NULL THEN 'MALFORMED_DATE'
                        WHEN start_date > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN stop_date IS NOT NULL AND stop_date > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN start_date < raw_birthdate THEN 'DATE_BEFORE_BIRTH'
                        WHEN stop_date IS NOT NULL AND stop_date < raw_birthdate THEN 'DATE_BEFORE_BIRTH'
                        WHEN stop_date IS NOT NULL AND stop_date < start_date THEN 'STOP_BEFORE_START'
                        ELSE NULL
                    END AS base_rule
                FROM parsed
            ),
            deduped AS (
                SELECT
                    *,
                    CASE
                        WHEN base_rule IS NULL THEN
                            row_number() OVER (
                                PARTITION BY anon_id, code, description, start_date, stop_date
                                ORDER BY source_row
                            )
                        ELSE 1
                    END AS dup_rn
                FROM flagged
            )
            SELECT
                source_row,
                raw_patient,
                anon_id,
                code,
                description,
                start_raw,
                stop_raw,
                start_date,
                stop_date,
                date_shift_days,
                CASE
                    WHEN base_rule IS NOT NULL THEN base_rule
                    WHEN dup_rn > 1 THEN 'EXACT_DUPLICATE'
                    ELSE NULL
                END AS reject_rule
            FROM deduped
            """
        )

        _append_rejections(
            con,
            f"""
            SELECT
                'conditions.csv' AS source_file,
                source_row,
                reject_rule AS rule_code,
                CASE reject_rule
                    WHEN 'MISSING_KEY' THEN 'Missing required PATIENT, CODE, or START'
                    WHEN 'UNKNOWN_PATIENT' THEN 'PATIENT foreign key not found in valid patients'
                    WHEN 'MALFORMED_DATE' THEN 'Unparseable START or STOP date'
                    WHEN 'FUTURE_DATE' THEN 'START or STOP date exceeds ' || '{max_date}'
                    WHEN 'DATE_BEFORE_BIRTH' THEN 'Condition date precedes patient BIRTHDATE'
                    WHEN 'STOP_BEFORE_START' THEN 'STOP date precedes START date'
                    WHEN 'EXACT_DUPLICATE' THEN 'Exact duplicate condition record'
                END AS reason,
                'patient=' || {_masked_id_sql('raw_patient')}
                    || ',code=' || COALESCE(code, '<null>')
                    || ',start=' || COALESCE(start_raw, '<null>')
                    || ',stop=' || COALESCE(stop_raw, '<null>') AS raw_snippet
            FROM stg_conditions
            WHERE reject_rule IS NOT NULL
            """,
            logged_at_sql,
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE unshifted_conditions AS
            SELECT anon_id, code, description, start_date, stop_date
            FROM stg_conditions
            WHERE reject_rule IS NULL
            """
        )

        con.execute(
            """
            CREATE TABLE clean_conditions AS
            SELECT
                anon_id,
                code,
                description,
                (start_date + to_days(date_shift_days))::DATE AS start_date,
                CASE
                    WHEN stop_date IS NOT NULL
                    THEN (stop_date + to_days(date_shift_days))::DATE
                    ELSE NULL
                END AS stop_date
            FROM stg_conditions
            WHERE reject_rule IS NULL
            """
        )

        cond_raw_count = con.execute("SELECT COUNT(*) FROM raw_conditions").fetchone()[0]
        cond_clean_count = con.execute("SELECT COUNT(*) FROM clean_conditions").fetchone()[0]
        cond_rej_count = con.execute("SELECT COUNT(*) FROM rejections WHERE source_file = 'conditions.csv'").fetchone()[0]
        con.execute("DROP TABLE IF EXISTS stg_conditions")
        con.execute("DROP TABLE IF EXISTS raw_conditions")

        # ------------------------------------------------------------------
        # 3. MEDICATIONS
        # ------------------------------------------------------------------
        med_cols = _load_raw_csv(con, "raw_medications", data_path / "medications.csv")
        m_pat = _col_expr(med_cols, "PATIENT")
        m_code = _col_expr(med_cols, "CODE")
        m_desc = _col_expr(med_cols, "DESCRIPTION")
        m_start_raw = _col_expr(med_cols, "START")
        m_stop_raw = _col_expr(med_cols, "STOP")

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE stg_medications AS
            WITH parsed AS (
                SELECT
                    r.__source_row AS source_row,
                    {m_pat} AS raw_patient,
                    {m_code} AS code,
                    {m_desc} AS description,
                    {_normalize_drug_sql(m_desc)} AS normalized_drug,
                    {m_start_raw} AS start_raw,
                    {m_stop_raw} AS stop_raw,
                    {_parse_date_sql(m_start_raw)} AS start_date,
                    {_parse_date_sql(m_stop_raw)} AS stop_date,
                    pl.anon_id,
                    pl.raw_birthdate,
                    pl.date_shift_days
                FROM raw_medications r
                LEFT JOIN patient_lookup pl ON {m_pat} = pl.raw_id
            ),
            flagged AS (
                SELECT
                    *,
                    CASE
                        WHEN raw_patient IS NULL OR code IS NULL OR start_raw IS NULL THEN 'MISSING_KEY'
                        WHEN anon_id IS NULL THEN 'UNKNOWN_PATIENT'
                        WHEN start_date IS NULL THEN 'MALFORMED_DATE'
                        WHEN stop_raw IS NOT NULL AND stop_date IS NULL THEN 'MALFORMED_DATE'
                        WHEN start_date > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN stop_date IS NOT NULL AND stop_date > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN start_date < raw_birthdate THEN 'DATE_BEFORE_BIRTH'
                        WHEN stop_date IS NOT NULL AND stop_date < raw_birthdate THEN 'DATE_BEFORE_BIRTH'
                        WHEN stop_date IS NOT NULL AND stop_date < start_date THEN 'STOP_BEFORE_START'
                        ELSE NULL
                    END AS base_rule
                FROM parsed
            ),
            deduped AS (
                SELECT
                    *,
                    CASE
                        WHEN base_rule IS NULL THEN
                            row_number() OVER (
                                PARTITION BY anon_id, code, description, start_date, stop_date
                                ORDER BY source_row
                            )
                        ELSE 1
                    END AS dup_rn
                FROM flagged
            )
            SELECT
                source_row,
                raw_patient,
                anon_id,
                code,
                description,
                normalized_drug,
                start_raw,
                stop_raw,
                start_date,
                stop_date,
                date_shift_days,
                CASE
                    WHEN base_rule IS NOT NULL THEN base_rule
                    WHEN dup_rn > 1 THEN 'EXACT_DUPLICATE'
                    ELSE NULL
                END AS reject_rule
            FROM deduped
            """
        )

        _append_rejections(
            con,
            f"""
            SELECT
                'medications.csv' AS source_file,
                source_row,
                reject_rule AS rule_code,
                CASE reject_rule
                    WHEN 'MISSING_KEY' THEN 'Missing required PATIENT, CODE, or START'
                    WHEN 'UNKNOWN_PATIENT' THEN 'PATIENT foreign key not found in valid patients'
                    WHEN 'MALFORMED_DATE' THEN 'Unparseable START or STOP date'
                    WHEN 'FUTURE_DATE' THEN 'START or STOP date exceeds ' || '{max_date}'
                    WHEN 'DATE_BEFORE_BIRTH' THEN 'Medication date precedes patient BIRTHDATE'
                    WHEN 'STOP_BEFORE_START' THEN 'STOP date precedes START date'
                    WHEN 'EXACT_DUPLICATE' THEN 'Exact duplicate medication record'
                END AS reason,
                'patient=' || {_masked_id_sql('raw_patient')}
                    || ',code=' || COALESCE(code, '<null>')
                    || ',drug=' || COALESCE(SUBSTR(description, 1, 60), '<null>')
                    || ',start=' || COALESCE(start_raw, '<null>') AS raw_snippet
            FROM stg_medications
            WHERE reject_rule IS NOT NULL
            """,
            logged_at_sql,
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE unshifted_medications AS
            SELECT anon_id, code, description, normalized_drug, start_date, stop_date
            FROM stg_medications
            WHERE reject_rule IS NULL
            """
        )

        con.execute(
            """
            CREATE TABLE clean_medications AS
            SELECT
                anon_id,
                code,
                description,
                normalized_drug,
                (start_date + to_days(date_shift_days))::DATE AS start_date,
                CASE
                    WHEN stop_date IS NOT NULL
                    THEN (stop_date + to_days(date_shift_days))::DATE
                    ELSE NULL
                END AS stop_date
            FROM stg_medications
            WHERE reject_rule IS NULL
            """
        )

        med_raw_count = con.execute("SELECT COUNT(*) FROM raw_medications").fetchone()[0]
        med_clean_count = con.execute("SELECT COUNT(*) FROM clean_medications").fetchone()[0]
        med_rej_count = con.execute("SELECT COUNT(*) FROM rejections WHERE source_file = 'medications.csv'").fetchone()[0]
        con.execute("DROP TABLE IF EXISTS stg_medications")
        con.execute("DROP TABLE IF EXISTS raw_medications")

        # ------------------------------------------------------------------
        # 4. OBSERVATIONS (largest file: ~1.48M rows — processed inside DuckDB)
        # ------------------------------------------------------------------
        obs_cols = _load_raw_csv(con, "raw_observations", data_path / "observations.csv")
        o_pat = _col_expr(obs_cols, "PATIENT")
        o_date_raw = _col_expr(obs_cols, "DATE")
        o_code = _col_expr(obs_cols, "CODE")
        o_desc = _col_expr(obs_cols, "DESCRIPTION")
        o_val_raw = _col_expr(obs_cols, "VALUE")
        o_units = _col_expr(obs_cols, "UNITS")

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE stg_observations AS
            WITH parsed AS (
                SELECT
                    r.__source_row AS source_row,
                    {o_pat} AS raw_patient,
                    {o_date_raw} AS date_raw,
                    {_parse_date_sql(o_date_raw)} AS obs_date,
                    {o_code} AS code,
                    {o_desc} AS description,
                    {o_val_raw} AS value_raw,
                    {_parse_double_sql(o_val_raw)} AS value_num,
                    {o_units} AS units,
                    pl.anon_id,
                    pl.raw_birthdate,
                    pl.date_shift_days
                FROM raw_observations r
                LEFT JOIN patient_lookup pl ON {o_pat} = pl.raw_id
            ),
            flagged AS (
                SELECT
                    *,
                    CASE
                        WHEN raw_patient IS NULL OR date_raw IS NULL OR code IS NULL THEN 'MISSING_KEY'
                        WHEN anon_id IS NULL THEN 'UNKNOWN_PATIENT'
                        WHEN obs_date IS NULL THEN 'MALFORMED_DATE'
                        WHEN obs_date > {max_date_sql} THEN 'FUTURE_DATE'
                        WHEN obs_date < raw_birthdate THEN 'DATE_BEFORE_BIRTH'
                        WHEN code = '{HBA1C_LOINC}' AND COALESCE(units, '') <> '{HBA1C_UNIT}' THEN 'WRONG_UNIT'
                        WHEN code = '{HBA1C_LOINC}' AND value_num IS NULL THEN 'NON_NUMERIC_VALUE'
                        WHEN code <> '{HBA1C_LOINC}' AND units IS NOT NULL AND value_raw IS NOT NULL AND value_num IS NULL THEN 'NON_NUMERIC_VALUE'
                        WHEN code = '{HBA1C_LOINC}' AND (value_num <= {HBA1C_MIN_PLAUSIBLE} OR value_num > {HBA1C_MAX_PLAUSIBLE}) THEN 'IMPOSSIBLE_VALUE'
                        ELSE NULL
                    END AS base_rule
                FROM parsed
            ),
            deduped AS (
                SELECT
                    *,
                    CASE
                        WHEN base_rule IS NULL THEN
                            row_number() OVER (
                                PARTITION BY anon_id, obs_date, code, description, value_raw, units
                                ORDER BY source_row
                            )
                        ELSE 1
                    END AS dup_rn
                FROM flagged
            )
            SELECT
                source_row,
                raw_patient,
                anon_id,
                date_raw,
                obs_date,
                code,
                description,
                value_raw,
                value_num,
                units,
                date_shift_days,
                CASE
                    WHEN base_rule IS NOT NULL THEN base_rule
                    WHEN dup_rn > 1 THEN 'EXACT_DUPLICATE'
                    ELSE NULL
                END AS reject_rule
            FROM deduped
            """
        )

        _append_rejections(
            con,
            f"""
            SELECT
                'observations.csv' AS source_file,
                source_row,
                reject_rule AS rule_code,
                CASE reject_rule
                    WHEN 'MISSING_KEY' THEN 'Missing required PATIENT, DATE, or CODE'
                    WHEN 'UNKNOWN_PATIENT' THEN 'PATIENT foreign key not found in valid patients'
                    WHEN 'MALFORMED_DATE' THEN 'Unparseable observation DATE'
                    WHEN 'FUTURE_DATE' THEN 'Observation DATE exceeds ' || '{max_date}'
                    WHEN 'DATE_BEFORE_BIRTH' THEN 'Observation DATE precedes patient BIRTHDATE'
                    WHEN 'WRONG_UNIT' THEN 'HbA1c (4548-4) must have unit %'
                    WHEN 'NON_NUMERIC_VALUE' THEN 'Non-numeric value for quantitative observation or HbA1c'
                    WHEN 'IMPOSSIBLE_VALUE' THEN 'HbA1c value outside clinically plausible range (0, 30]'
                    WHEN 'EXACT_DUPLICATE' THEN 'Exact duplicate observation record'
                END AS reason,
                'patient=' || {_masked_id_sql('raw_patient')}
                    || ',date=' || COALESCE(date_raw, '<null>')
                    || ',code=' || COALESCE(code, '<null>')
                    || ',val=' || COALESCE(SUBSTR(value_raw, 1, 32), '<null>')
                    || ',unit=' || COALESCE(units, '<null>') AS raw_snippet
            FROM stg_observations
            WHERE reject_rule IS NOT NULL
            """,
            logged_at_sql,
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE unshifted_observations AS
            SELECT anon_id, obs_date, code, description, value_raw, value_num, units
            FROM stg_observations
            WHERE reject_rule IS NULL
            """
        )

        con.execute(
            """
            CREATE TABLE clean_observations AS
            SELECT
                anon_id,
                (obs_date + to_days(date_shift_days))::DATE AS obs_date,
                code,
                description,
                value_raw,
                value_num,
                units
            FROM stg_observations
            WHERE reject_rule IS NULL
            """
        )

        obs_raw_count = con.execute("SELECT COUNT(*) FROM raw_observations").fetchone()[0]
        obs_clean_count = con.execute("SELECT COUNT(*) FROM clean_observations").fetchone()[0]
        obs_rej_count = con.execute("SELECT COUNT(*) FROM rejections WHERE source_file = 'observations.csv'").fetchone()[0]
        con.execute("DROP TABLE IF EXISTS stg_observations")
        con.execute("DROP TABLE IF EXISTS raw_observations")

        # ------------------------------------------------------------------
        # 5. RESEARCH QUESTION PROOF (Unshifted vs Shifted)
        # ------------------------------------------------------------------
        rq_unshifted = _compute_rq_sql(
            con,
            "unshifted_patients",
            "unshifted_conditions",
            "unshifted_medications",
            "unshifted_observations",
            "anon_id",
            "birthdate",
            "code",
            "normalized_drug",
            "description",
            "start_date",
            "obs_date",
            "code",
            "value_num",
            "units",
        )
        rq_shifted = _compute_rq_sql(
            con,
            "clean_patients",
            "clean_conditions",
            "clean_medications",
            "clean_observations",
            "anon_id",
            "birthdate",
            "code",
            "normalized_drug",
            "description",
            "start_date",
            "obs_date",
            "code",
            "value_num",
            "units",
        )

        # Drop all unshifted / raw mapping temp tables before finishing
        con.execute("DROP TABLE IF EXISTS unshifted_observations")
        con.execute("DROP TABLE IF EXISTS unshifted_medications")
        con.execute("DROP TABLE IF EXISTS unshifted_conditions")
        con.execute("DROP TABLE IF EXISTS unshifted_patients")
        con.execute("DROP TABLE IF EXISTS patient_lookup")
        con.execute("DROP TABLE IF EXISTS patient_map")

        # Verify zero forbidden PII columns leaked into clean_* tables
        _verify_no_pii_columns(con)

        # Build rejection summary table for fast governance inspection
        con.execute(
            """
            CREATE TABLE rejection_summary AS
            SELECT
                source_file,
                rule_code,
                COUNT(*)::BIGINT AS rejected_rows,
                MIN(reason) AS sample_reason
            FROM rejections
            GROUP BY source_file, rule_code
            ORDER BY source_file, rejected_rows DESC, rule_code
            """
        )

        runtime_seconds = round(time.perf_counter() - t0, 3)
        peak_rss_mb = _current_rss_mb()

        total_raw = pat_raw_count + cond_raw_count + med_raw_count + obs_raw_count
        total_clean = pat_clean_count + cond_clean_count + med_clean_count + obs_clean_count
        total_rejected = pat_rej_count + cond_rej_count + med_rej_count + obs_rej_count

        # Exact conservation invariant
        if total_raw != total_clean + total_rejected:
            raise RuntimeError(
                f"Row accounting mismatch: raw={total_raw} != clean={total_clean} + rejected={total_rejected}"
            )

        counts_match = rq_unshifted["answer_count"] == rq_shifted["answer_count"]
        meta_rows = [
            ("data_dir_name", data_path.name),
            ("db_file_name", out_db_path.name),
            ("shift_dates_enabled", str(bool(shift_dates)).lower()),
            ("date_shift_range", "-180 to +180 days (deterministic per-patient HMAC)" if shift_dates else "disabled (0 days)"),
            ("max_valid_date", max_date),
            ("pseudonym_algorithm", "HMAC-SHA256 -> ANON_<16-HEX>"),
            ("pii_columns_dropped", ", ".join(dropped_pii_cols) if dropped_pii_cols else "none_present"),
            ("patients_raw", str(pat_raw_count)),
            ("patients_clean", str(pat_clean_count)),
            ("patients_rejected", str(pat_rej_count)),
            ("conditions_raw", str(cond_raw_count)),
            ("conditions_clean", str(cond_clean_count)),
            ("conditions_rejected", str(cond_rej_count)),
            ("medications_raw", str(med_raw_count)),
            ("medications_clean", str(med_clean_count)),
            ("medications_rejected", str(med_rej_count)),
            ("observations_raw", str(obs_raw_count)),
            ("observations_clean", str(obs_clean_count)),
            ("observations_rejected", str(obs_rej_count)),
            ("total_raw_rows", str(total_raw)),
            ("total_clean_rows", str(total_clean)),
            ("total_rejected_rows", str(total_rejected)),
            ("rq_count_unshifted", str(rq_unshifted["answer_count"])),
            ("rq_count_shifted", str(rq_shifted["answer_count"])),
            ("rq_counts_match", str(counts_match).lower()),
            ("rq_delta", str(rq_shifted["answer_count"] - rq_unshifted["answer_count"])),
            ("rq_diabetes_patients", str(rq_shifted["diabetes_patients"])),
            ("rq_metformin_patients", str(rq_shifted["metformin_patients"])),
            ("rq_adult_t2d_metformin", str(rq_shifted["adult_diabetes_metformin_patients"])),
            ("runtime_seconds", str(runtime_seconds)),
            ("rss_mb", str(peak_rss_mb)),
            ("executed_at_utc", executed_at.isoformat(sep=" ")),
        ]

        con.execute("CREATE TABLE pipeline_metadata (key VARCHAR PRIMARY KEY, value VARCHAR)")
        con.executemany("INSERT INTO pipeline_metadata (key, value) VALUES (?, ?)", meta_rows)

        summary_df = con.execute("SELECT * FROM rejection_summary").df()
    finally:
        con.close()

    result = {
        "db_path": str(out_db_path),
        "shift_dates": shift_dates,
        "runtime_seconds": runtime_seconds,
        "rss_mb": peak_rss_mb,
        "tables": {
            "patients.csv": {"raw": pat_raw_count, "clean": pat_clean_count, "rejected": pat_rej_count},
            "conditions.csv": {"raw": cond_raw_count, "clean": cond_clean_count, "rejected": cond_rej_count},
            "medications.csv": {"raw": med_raw_count, "clean": med_clean_count, "rejected": med_rej_count},
            "observations.csv": {"raw": obs_raw_count, "clean": obs_clean_count, "rejected": obs_rej_count},
        },
        "totals": {"raw": total_raw, "clean": total_clean, "rejected": total_rejected},
        "research_question": {
            "unshifted_count": rq_unshifted["answer_count"],
            "shifted_count": rq_shifted["answer_count"],
            "counts_match": counts_match,
            "delta": rq_shifted["answer_count"] - rq_unshifted["answer_count"],
            "diabetes_patients": rq_shifted["diabetes_patients"],
            "metformin_patients": rq_shifted["metformin_patients"],
            "adult_diabetes_metformin_patients": rq_shifted["adult_diabetes_metformin_patients"],
        },
        "rejection_summary": summary_df.to_dict(orient="records"),
        "pii_columns_dropped": dropped_pii_cols,
    }

    if verbose:
        print_pipeline_report(result)

    return result


def print_pipeline_report(result: dict[str, Any]) -> None:
    """Print clean CLI summary tables without emojis."""
    print("=" * 72)
    print("CLINICALVAULT ETL & PRIVACY PIPELINE SUMMARY")
    print("=" * 72)
    print(f"Database:       {result['db_path']}")
    print(f"Date Shifting:  {'Enabled (-180 to +180 days)' if result['shift_dates'] else 'Disabled'}")
    print(f"Runtime:        {result['runtime_seconds']:.3f} s")
    if result["rss_mb"] > 0:
        print(f"Process RSS:    {result['rss_mb']:.1f} MB")
    print(f"PII Dropped:    {', '.join(result['pii_columns_dropped']) or 'None present'}")
    print("-" * 72)
    print(f"{'Source File':<20} {'Raw':>12} {'Clean':>12} {'Rejected':>12}")
    print("-" * 72)
    for fname, counts in result["tables"].items():
        print(f"{fname:<20} {counts['raw']:>12,} {counts['clean']:>12,} {counts['rejected']:>12,}")
    t = result["totals"]
    print("-" * 72)
    print(f"{'TOTAL':<20} {t['raw']:>12,} {t['clean']:>12,} {t['rejected']:>12,}")
    print("-" * 72)
    print("REJECTIONS BY RULE")
    print("-" * 72)
    rows = result["rejection_summary"]
    if not rows:
        print("  (Zero rows rejected)")
    else:
        print(f"{'Source File':<18} {'Rule Code':<22} {'Rows':>10}  Reason")
        for r in rows:
            print(f"{r['source_file']:<18} {r['rule_code']:<22} {int(r['rejected_rows']):>10,}  {r['sample_reason']}")
    print("-" * 72)
    rq = result["research_question"]
    print("PRIMARY RESEARCH QUESTION")
    print("  Adult (18+) T2D patients with HbA1c > 5.7% after first metformin date:")
    print(f"  - T2D patients (SNOMED 44054006):       {rq['diabetes_patients']:,}")
    print(f"  - Metformin patients:                   {rq['metformin_patients']:,}")
    print(f"  - Adult T2D + metformin cohort:         {rq['adult_diabetes_metformin_patients']:,}")
    print(f"  - Final Answer (unshifted dates):       {rq['unshifted_count']:,}")
    print(f"  - Final Answer (shifted dates):         {rq['shifted_count']:,}")
    print(f"  - Invariance check (delta == 0):        {'PASS' if rq['counts_match'] else 'CHECK DELTA (' + str(rq['delta']) + ')'}")
    print("=" * 72)


def solve_research_question(db_path: str | Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Compute primary research question directly from clean DuckDB tables."""
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(f"Clean database not found: {path}")

    con = duckdb.connect(str(path), read_only=True)
    try:
        rq = _compute_rq_sql(
            con,
            "clean_patients",
            "clean_conditions",
            "clean_medications",
            "clean_observations",
            "anon_id",
            "birthdate",
            "code",
            "normalized_drug",
            "description",
            "start_date",
            "obs_date",
            "code",
            "value_num",
            "units",
        )
        meta = dict(con.execute("SELECT key, value FROM pipeline_metadata").fetchall())
    finally:
        con.close()

    unshifted = int(meta.get("rq_count_unshifted", rq["answer_count"]))
    shifted = int(meta.get("rq_count_shifted", rq["answer_count"]))
    shift_enabled = meta.get("shift_dates_enabled", "false") == "true"

    return {
        "answer_count": rq["answer_count"],
        "diabetes_patients": rq["diabetes_patients"],
        "metformin_patients": rq["metformin_patients"],
        "adult_diabetes_metformin_patients": rq["adult_diabetes_metformin_patients"],
        "shift_dates_enabled": shift_enabled,
        "unshifted_count": unshifted,
        "shifted_count": shifted,
        "counts_match": unshifted == shifted,
        "delta": shifted - unshifted,
    }


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        writer.writerows(rows)


def generate_synthetic_dataset(target_dir: str | Path, num_patients: int = 25, include_bad_rows: bool = True) -> dict[str, int]:
    """
    Generate a reproducible synthetic mini-dataset for pipeline verification.
    Never writes real patient data. Returns expected counts for assertions.
    """
    out = Path(target_dir)
    out.mkdir(parents=True, exist_ok=True)

    pat_headers = [
        "Id", "BIRTHDATE", "DEATHDATE", "SSN", "DRIVERS", "PASSPORT",
        "PREFIX", "FIRST", "LAST", "SUFFIX", "MAIDEN",
        "RACE", "ETHNICITY", "GENDER", "BIRTHPLACE", "ADDRESS",
        "CITY", "STATE", "COUNTY", "ZIP", "LAT", "LON",
    ]
    cond_headers = ["START", "STOP", "PATIENT", "CODE", "DESCRIPTION"]
    med_headers = ["START", "STOP", "PATIENT", "CODE", "DESCRIPTION"]
    obs_headers = ["DATE", "PATIENT", "CODE", "DESCRIPTION", "VALUE", "UNITS"]

    pat_rows: list[list[Any]] = []
    cond_rows: list[list[Any]] = []
    med_rows: list[list[Any]] = []
    obs_rows: list[list[Any]] = []

    expected_qualifying = 0
    for i in range(1, num_patients + 1):
        pid = f"SYNTH-PAT-{i:04d}"
        # First 2 patients are under 18 at metformin start; remaining are adults
        birth_year = 2006 if i <= 2 else (1960 + (i % 30))
        bdate = f"{birth_year}-05-15"
        pat_rows.append([
            pid, bdate, "", f"999-00-{i:04d}", f"S{i:07d}", f"P{i:07d}",
            "Mr." if i % 2 == 0 else "Ms.", f"TestFirst{i}", f"TestLast{i}", "", "",
            "white", "nonhispanic", "M" if i % 2 == 0 else "F",
            "Boston", f"{100 + i} Main St", "Boston", "MA", "Suffolk", "02101",
            "42.3601", "-71.0589",
        ])

        # First 18 patients have Type 2 Diabetes (44054006)
        has_t2d = i <= max(18, int(num_patients * 0.72))
        if has_t2d:
            cond_rows.append(["2020-01-10", "", pid, DIABETES_SNOMED, "Diabetes"])

        # Rare condition on exactly 3 patients to verify < 10 suppression
        if i in (3, 4, 5):
            cond_rows.append(["2021-02-01", "", pid, "999999001", "Rare Synthetic Disorder"])

        # Metformin with varying formulations to test normalization
        if i <= max(20, int(num_patients * 0.80)):
            drug_desc = (
                "Metformin hydrochloride 500 MG Oral Tablet"
                if i % 2 == 0
                else "24 HR METFORMIN hydrochloride 1000 MG Extended Release"
            )
            start_str = "2021-06-01T08:30:00Z" if i % 3 == 0 else "2021-06-01"
            med_rows.append([start_str, "", pid, "860975", drug_desc])

            # HbA1c observations:
            # - i <= 2: pediatric (<18 at metformin start), even if HbA1c > 5.7
            # - i == 6: HbA1c > 5.7 ONLY on same day as metformin (must NOT qualify)
            # - i == 7: HbA1c == 5.7 strictly later (must NOT qualify, rule is > 5.7)
            # - i in 8..18: adult T2D with HbA1c > 5.7 strictly later (MUST qualify)
            if i == 6:
                obs_rows.append(["2021-06-01T15:00:00Z", pid, HBA1C_LOINC, "Hemoglobin A1c", "6.8", "%"])
            elif i == 7:
                obs_rows.append(["2021-09-15", pid, HBA1C_LOINC, "Hemoglobin A1c", "5.7", "%"])
            elif i == 8:
                obs_rows.append(["2021-09-15T10:00:00Z", pid, HBA1C_LOINC, "Hemoglobin A1c", "7.2", "%"])
                obs_rows.append(["2022-03-01", pid, HBA1C_LOINC, "Hemoglobin A1c", "6.4", "%"])
            else:
                hba1c = round(5.9 + (i % 5) * 0.4, 1)
                obs_rows.append(["2021-10-12T09:15:00Z", pid, HBA1C_LOINC, "Hemoglobin A1c", str(hba1c), "%"])

            if i >= 3 and has_t2d and i not in (6, 7):
                expected_qualifying += 1

        # Qualitative observation (no unit) should stay clean, NOT falsely rejected
        obs_rows.append(["2021-06-01", pid, "72166-2", "Tobacco smoking status", "Never smoker", ""])

    if include_bad_rows:
        # 1. Exact duplicate rows
        cond_rows.append(cond_rows[0][:])
        med_rows.append(med_rows[0][:])
        obs_rows.append(obs_rows[0][:])
        # 2. Wrong lab units on HbA1c
        obs_rows.append(["2022-01-01", "SYNTH-PAT-0003", HBA1C_LOINC, "Hemoglobin A1c", "48", "mmol/mol"])
        obs_rows.append(["2022-01-02", "SYNTH-PAT-0004", HBA1C_LOINC, "Hemoglobin A1c", "120", "mg/dL"])
        # 3. Non-numeric lab values
        obs_rows.append(["2022-01-03", "SYNTH-PAT-0005", HBA1C_LOINC, "Hemoglobin A1c", "pending", "%"])
        obs_rows.append(["2022-01-04", "SYNTH-PAT-0005", "2339-0", "Glucose", "INVALID", "mg/dL"])
        # 4. Impossible future and pre-birth dates
        med_rows.append(["2099-01-01", "", "SYNTH-PAT-0003", "860975", "Metformin 500 MG"])
        obs_rows.append(["1900-01-01", "SYNTH-PAT-0003", HBA1C_LOINC, "Hemoglobin A1c", "6.9", "%"])
        cond_rows.append(["not-a-date", "", "SYNTH-PAT-0003", "44054006", "Diabetes"])
        # 5. Unknown orphan patient foreign keys
        cond_rows.append(["2022-01-01", "", "UNKNOWN-PATIENT-9999", "44054006", "Diabetes"])
        med_rows.append(["2022-01-01", "", "UNKNOWN-PATIENT-9999", "860975", "Metformin 500 MG"])
        obs_rows.append(["2022-01-01", "UNKNOWN-PATIENT-9999", HBA1C_LOINC, "Hemoglobin A1c", "7.1", "%"])
        # 6. Impossible HbA1c value
        obs_rows.append(["2022-01-05", "SYNTH-PAT-0003", HBA1C_LOINC, "Hemoglobin A1c", "-3.2", "%"])

    _write_csv(out / "patients.csv", pat_headers, pat_rows)
    _write_csv(out / "conditions.csv", cond_headers, cond_rows)
    _write_csv(out / "medications.csv", med_headers, med_rows)
    _write_csv(out / "observations.csv", obs_headers, obs_rows)

    return {
        "patients": num_patients,
        "expected_qualifying": expected_qualifying,
        "rare_condition_patients": 3,
    }


def run_adverse_input_tests() -> list[dict[str, Any]]:
    """
    Execute automated adverse stress tests against a temporary synthetic dataset.
    Proves wrong lab units, impossible dates, unknown patients, narrow queries (< 10),
    and raw PII leakage are each explicitly caught and blocked.
    """
    # Lazy import to avoid circular imports when query_api imports pipeline helpers
    from query_api import PrivacyBlockedError, safe_patient_count

    results: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="clinicalvault_adverse_") as tmp:
        tmp_path = Path(tmp)
        data_dir = tmp_path / "synthetic_bad"
        db_file = tmp_path / "adverse_clean.duckdb"
        expected = generate_synthetic_dataset(data_dir, num_patients=25, include_bad_rows=True)

        run_info = run_pipeline(
            data_dir=data_dir,
            db_path=db_file,
            shift_dates=True,
            verbose=False,
        )

        con = duckdb.connect(str(db_file), read_only=True)
        try:
            def _count_rule(source_file: str, rule_code: str) -> int:
                return int(
                    con.execute(
                        "SELECT COUNT(*) FROM rejections WHERE source_file = ? AND rule_code = ?",
                        [source_file, rule_code],
                    ).fetchone()[0]
                )

            wrong_unit_cnt = _count_rule("observations.csv", "WRONG_UNIT")
            results.append({
                "test_id": "ADV-01",
                "name": "Wrong Lab Unit Rejection (HbA1c mmol/mol & mg/dL)",
                "expected": "2 rejected rows logged under WRONG_UNIT",
                "actual": f"{wrong_unit_cnt} rejected row(s) logged under WRONG_UNIT",
                "passed": wrong_unit_cnt == 2,
            })

            future_cnt = _count_rule("medications.csv", "FUTURE_DATE")
            prebirth_cnt = _count_rule("observations.csv", "DATE_BEFORE_BIRTH")
            malformed_cnt = _count_rule("conditions.csv", "MALFORMED_DATE")
            results.append({
                "test_id": "ADV-02",
                "name": "Impossible & Malformed Date Rejection (2099, 1900, invalid)",
                "expected": "FUTURE_DATE=1, DATE_BEFORE_BIRTH=1, MALFORMED_DATE=1",
                "actual": f"FUTURE_DATE={future_cnt}, DATE_BEFORE_BIRTH={prebirth_cnt}, MALFORMED_DATE={malformed_cnt}",
                "passed": future_cnt == 1 and prebirth_cnt == 1 and malformed_cnt == 1,
            })

            orphan_cond = _count_rule("conditions.csv", "UNKNOWN_PATIENT")
            orphan_med = _count_rule("medications.csv", "UNKNOWN_PATIENT")
            orphan_obs = _count_rule("observations.csv", "UNKNOWN_PATIENT")
            orphan_total = orphan_cond + orphan_med + orphan_obs
            results.append({
                "test_id": "ADV-03",
                "name": "Unknown Orphan Patient Foreign Key Rejection",
                "expected": "3 rejected rows across conditions, medications, observations",
                "actual": f"{orphan_total} rejected (cond={orphan_cond}, med={orphan_med}, obs={orphan_obs})",
                "passed": orphan_cond == 1 and orphan_med == 1 and orphan_obs == 1,
            })

            non_num_cnt = _count_rule("observations.csv", "NON_NUMERIC_VALUE")
            imp_val_cnt = _count_rule("observations.csv", "IMPOSSIBLE_VALUE")
            results.append({
                "test_id": "ADV-04",
                "name": "Non-Numeric & Impossible Lab Value Rejection",
                "expected": "NON_NUMERIC_VALUE=2, IMPOSSIBLE_VALUE=1",
                "actual": f"NON_NUMERIC_VALUE={non_num_cnt}, IMPOSSIBLE_VALUE={imp_val_cnt}",
                "passed": non_num_cnt == 2 and imp_val_cnt == 1,
            })

            dup_cnt = int(
                con.execute(
                    "SELECT COUNT(*) FROM rejections WHERE rule_code = 'EXACT_DUPLICATE'"
                ).fetchone()[0]
            )
            results.append({
                "test_id": "ADV-05",
                "name": "Exact Duplicate Row Deduplication",
                "expected": "3 duplicate rows removed and logged",
                "actual": f"{dup_cnt} duplicate row(s) removed and logged",
                "passed": dup_cnt == 3,
            })

            # Verify zero raw IDs or SSNs appear in clean tables
            raw_id_leak = int(
                con.execute(
                    "SELECT COUNT(*) FROM clean_patients WHERE anon_id LIKE 'SYNTH-PAT-%' OR anon_id NOT LIKE 'ANON_%'"
                ).fetchone()[0]
            )
            leaked_cols = []
            for tbl in ("clean_patients", "clean_conditions", "clean_medications", "clean_observations"):
                for col_info in con.execute(f"DESCRIBE {tbl}").fetchall():
                    if col_info[0].lower() in FORBIDDEN_PII_COLUMNS:
                        leaked_cols.append(f"{tbl}.{col_info[0]}")
            results.append({
                "test_id": "ADV-06",
                "name": "De-identification & Zero-PII Schema Audit",
                "expected": "0 forbidden columns and 0 raw patient UUIDs in clean tables",
                "actual": f"{len(leaked_cols)} forbidden column(s), {raw_id_leak} raw ID(s)",
                "passed": len(leaked_cols) == 0 and raw_id_leak == 0,
            })
        finally:
            con.close()

        # Test narrow cohort suppression (< 10 patients)
        blocked_ok = False
        blocked_msg = ""
        try:
            safe_patient_count(db_file, snomed_code="999999001")
        except PrivacyBlockedError as exc:
            blocked_ok = True
            blocked_msg = str(exc)

        allowed_resp = safe_patient_count(db_file, snomed_code=DIABETES_SNOMED)
        results.append({
            "test_id": "ADV-07",
            "name": "Small-Cell Suppression (< 10 Patients) Enforcement",
            "expected": "Rare cohort (n=3) blocked; T2D cohort (n=18) allowed",
            "actual": f"Rare blocked={blocked_ok} ({blocked_msg}); T2D returned count={allowed_resp['count']}",
            "passed": blocked_ok and allowed_resp["count"] == 18,
        })

        # Verify exact clinical calculation + date shift invariance
        rq = run_info["research_question"]
        results.append({
            "test_id": "ADV-08",
            "name": "Clinical Cohort Accuracy & Date-Shift Invariance",
            "expected": f"Exact qualifying count={expected['expected_qualifying']} and shifted==unshifted",
            "actual": f"unshifted={rq['unshifted_count']}, shifted={rq['shifted_count']}, match={rq['counts_match']}",
            "passed": (
                rq["unshifted_count"] == expected["expected_qualifying"]
                and rq["counts_match"]
            ),
        })

    return results


def print_adverse_test_report(results: list[dict[str, Any]]) -> bool:
    print("=" * 72)
    print("CLINICALVAULT AUTOMATED ADVERSE INPUT STRESS TESTS")
    print("=" * 72)
    all_passed = True
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        if not r["passed"]:
            all_passed = False
        print(f"[{status}] {r['test_id']}: {r['name']}")
        print(f"       Expected: {r['expected']}")
        print(f"       Actual:   {r['actual']}")
    print("-" * 72)
    passed_count = sum(1 for r in results if r["passed"])
    print(f"Summary: {passed_count}/{len(results)} adverse tests passed.")
    print("=" * 72)
    return all_passed


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="ClinicalVault: Privacy-first clinical ETL & audit pipeline."
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default=None,
        help="Path to directory containing patients.csv, conditions.csv, medications.csv, observations.csv",
    )
    parser.add_argument(
        "--db-path",
        "--out-db",
        dest="db_path",
        type=str,
        default=DEFAULT_DB_PATH,
        help="Output DuckDB database path (default: clinical_clean.duckdb)",
    )
    parser.add_argument(
        "--shift-dates",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Enable consistent per-patient random date shifting (default: True). Use --no-shift-dates to disable.",
    )
    parser.add_argument(
        "--max-date",
        type=str,
        default=DEFAULT_MAX_DATE,
        help=f"Maximum allowed calendar date YYYY-MM-DD (default: {DEFAULT_MAX_DATE})",
    )
    parser.add_argument(
        "--secret-key",
        type=str,
        default=None,
        help="Optional HMAC secret key (prefer CLINICAL_VAULT_SECRET env var in production).",
    )
    parser.add_argument(
        "--run-bad-tests",
        action="store_true",
        help="Run automated adverse input stress tests against a temporary synthetic dataset.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if not args.data_dir and not args.run_bad_tests:
        parser.error("--data-dir is required unless --run-bad-tests is specified alone.")

    if args.data_dir:
        run_pipeline(
            data_dir=args.data_dir,
            db_path=args.db_path,
            shift_dates=args.shift_dates,
            max_date=args.max_date,
            secret_key=args.secret_key,
            verbose=True,
        )

    if args.run_bad_tests:
        test_results = run_adverse_input_tests()
        ok = print_adverse_test_report(test_results)
        return 0 if ok else 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
