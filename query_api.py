"""
ClinicalVault Privacy-Safe Query API.

Provides both a standalone Python interface (`safe_patient_count`) and a FastAPI
service (`/query`) that return strictly aggregate patient counts while enforcing
Rule-of-10 small-cell suppression (< 10 patients blocked with HTTP 403).
Never exposes row-level patient records or pseudonymous patient IDs.
"""

from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field


DEFAULT_DB_PATH = os.environ.get("CLINICAL_VAULT_DB", "clinical_clean.duckdb")
MIN_CELL_SIZE = 10
ALLOWED_OPS = {">", ">=", "<", "<=", "="}
DIFFERENCING_WARN_THRESHOLD = 3


class PrivacyBlockedError(Exception):
    """Raised when a query violates small-cell suppression (< MIN_CELL_SIZE)."""

    def __init__(
        self,
        message: str = f"Small-cell suppression triggered (< {MIN_CELL_SIZE} patients)",
        min_cell_size: int = MIN_CELL_SIZE,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.min_cell_size = min_cell_size


# Lightweight in-memory query sequence log for differencing-attack awareness
_QUERY_HISTORY: list[dict[str, str]] = []


def _record_query_event(filter_dict: dict[str, Any], outcome: str) -> dict[str, Any]:
    canonical = "|".join(f"{k}={filter_dict[k]}" for k in sorted(filter_dict) if filter_dict[k] is not None)
    fp = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
    _QUERY_HISTORY.append(
        {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "filter_fingerprint": fp,
            "outcome": outcome,
        }
    )
    total_queries = len(_QUERY_HISTORY)
    return {
        "session_query_count": total_queries,
        "differencing_risk_notice": (
            "Multiple sequential queries detected. In production, enforce a formal "
            "query privacy budget and/or calibrated differential privacy noise to "
            "prevent differencing attacks."
            if total_queries >= DIFFERENCING_WARN_THRESHOLD
            else None
        ),
    }


def get_query_history_count() -> int:
    return len(_QUERY_HISTORY)


def reset_query_history() -> None:
    _QUERY_HISTORY.clear()


def _open_readonly(db_path: str | Path) -> duckdb.DuckDBPyConnection:
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(
            f"Clean database not found at '{path}'. Run pipeline.py first."
        )
    return duckdb.connect(str(path), read_only=True)


def get_metadata(db_path: str | Path = DEFAULT_DB_PATH) -> dict[str, Any]:
    """Return non-identifying pipeline metadata and aggregate row counts."""
    con = _open_readonly(db_path)
    try:
        rows = con.execute("SELECT key, value FROM pipeline_metadata").fetchall()
        meta = dict(rows)
        rej_summary = (
            con.execute(
                "SELECT source_file, rule_code, rejected_rows, sample_reason FROM rejection_summary"
            )
            .df()
            .to_dict(orient="records")
        )
    finally:
        con.close()
    return {"metadata": meta, "rejection_summary": rej_summary}


def get_safe_catalog(db_path: str | Path = DEFAULT_DB_PATH) -> dict[str, list[dict[str, Any]]]:
    """
    Return dropdown catalog items ONLY for codes/drugs/labs with >= MIN_CELL_SIZE
    distinct patients so UI selectors themselves never leak rare cohorts.
    """
    con = _open_readonly(db_path)
    try:
        conditions = con.execute(
            """
            SELECT code, COALESCE(MAX(description), code) AS description,
                   COUNT(DISTINCT anon_id) AS patient_count
            FROM clean_conditions
            GROUP BY code
            HAVING COUNT(DISTINCT anon_id) >= ?
            ORDER BY patient_count DESC, code
            LIMIT 100
            """,
            [MIN_CELL_SIZE],
        ).fetchall()

        drugs = con.execute(
            """
            SELECT normalized_drug, COUNT(DISTINCT anon_id) AS patient_count
            FROM clean_medications
            WHERE normalized_drug IS NOT NULL
            GROUP BY normalized_drug
            HAVING COUNT(DISTINCT anon_id) >= ?
            ORDER BY patient_count DESC, normalized_drug
            LIMIT 100
            """,
            [MIN_CELL_SIZE],
        ).fetchall()

        labs = con.execute(
            """
            SELECT code, COALESCE(MAX(description), code) AS description,
                   COALESCE(MAX(units), '') AS units,
                   COUNT(DISTINCT anon_id) AS patient_count
            FROM clean_observations
            WHERE value_num IS NOT NULL
            GROUP BY code
            HAVING COUNT(DISTINCT anon_id) >= ?
            ORDER BY patient_count DESC, code
            LIMIT 100
            """,
            [MIN_CELL_SIZE],
        ).fetchall()
    finally:
        con.close()

    return {
        "conditions": [
            {"code": r[0], "description": r[1], "patient_count": int(r[2])}
            for r in conditions
        ],
        "drugs": [
            {"normalized_drug": r[0], "patient_count": int(r[1])}
            for r in drugs
        ],
        "labs": [
            {"code": r[0], "description": r[1], "units": r[2], "patient_count": int(r[3])}
            for r in labs
        ],
    }


def safe_patient_count(
    db_path: str | Path = DEFAULT_DB_PATH,
    snomed_code: str | None = None,
    drug_name: str | None = None,
    lab_loinc: str | None = None,
    lab_op: str | None = ">",
    lab_threshold: float | None = None,
    lab_unit: str | None = None,
    min_age: int | None = None,
    max_age: int | None = None,
    post_drug_only: bool = False,
    gender: str | None = None,
    state: str | None = None,
) -> dict[str, Any]:
    """
    Execute an aggregate distinct-patient count query against clean DuckDB tables.
    Raises PrivacyBlockedError if the resulting count is strictly below MIN_CELL_SIZE (10).
    Never returns patient IDs or row-level data.
    """
    clean_snomed = snomed_code.strip() if snomed_code and snomed_code.strip() else None
    clean_drug = drug_name.strip().lower() if drug_name and drug_name.strip() else None
    clean_loinc = lab_loinc.strip() if lab_loinc and lab_loinc.strip() else None
    clean_unit = lab_unit.strip() if lab_unit and lab_unit.strip() else None
    clean_gender = gender.strip().upper() if gender and gender.strip() else None
    clean_state = state.strip().upper() if state and state.strip() else None

    if clean_loinc and lab_threshold is not None:
        if lab_op not in ALLOWED_OPS:
            raise ValueError(f"Unsupported lab operator '{lab_op}'. Allowed: {sorted(ALLOWED_OPS)}")
        if post_drug_only and not clean_drug:
            raise ValueError("post_drug_only requires drug_name to be specified.")

    filters_applied = {
        "snomed_code": clean_snomed,
        "drug_name": clean_drug,
        "lab_loinc": clean_loinc,
        "lab_op": lab_op if (clean_loinc and lab_threshold is not None) else None,
        "lab_threshold": lab_threshold if clean_loinc else None,
        "lab_unit": clean_unit if clean_loinc else None,
        "min_age": min_age,
        "max_age": max_age,
        "post_drug_only": post_drug_only if (clean_drug and clean_loinc) else False,
        "gender": clean_gender,
        "state": clean_state,
    }

    con = _open_readonly(db_path)
    try:
        meta = dict(con.execute("SELECT key, value FROM pipeline_metadata").fetchall())
        ref_date = meta.get("max_valid_date", "2026-12-31")

        ctes: list[str] = []
        cte_params: list[Any] = []
        joins: list[str] = []
        wheres: list[str] = ["1 = 1"]
        where_params: list[Any] = []

        # Base patient attributes (WHERE clause)
        if clean_gender is not None:
            wheres.append("UPPER(COALESCE(p.gender, '')) = ?")
            where_params.append(clean_gender)
        if clean_state is not None:
            wheres.append("UPPER(COALESCE(p.state, '')) = ?")
            where_params.append(clean_state)

        # Diagnosis filter (CTE)
        if clean_snomed is not None:
            ctes.append(
                "cond_match AS (SELECT DISTINCT anon_id FROM clean_conditions WHERE code = ?)"
            )
            cte_params.append(clean_snomed)
            joins.append("INNER JOIN cond_match cm ON p.anon_id = cm.anon_id")

        # Medication filter (CTE: captures earliest drug start date per patient)
        if clean_drug is not None:
            ctes.append(
                """
                drug_match AS (
                    SELECT anon_id, MIN(start_date) AS first_drug_date
                    FROM clean_medications
                    WHERE normalized_drug = ?
                       OR LOWER(COALESCE(description, '')) LIKE ?
                    GROUP BY anon_id
                )
                """.strip()
            )
            cte_params.append(clean_drug)
            cte_params.append(f"%{clean_drug}%")
            joins.append("INNER JOIN drug_match dm ON p.anon_id = dm.anon_id")

        # Age filter (WHERE clause): evaluated at first_drug_date when drug is selected, else ref_date
        if min_age is not None:
            if min_age < 0 or min_age > 130:
                raise ValueError("min_age must be between 0 and 130.")
            if clean_drug is not None:
                age_ref_expr = "dm.first_drug_date"
            else:
                age_ref_expr = "CAST(? AS DATE)"
                where_params.append(ref_date)
            wheres.append(f"{age_ref_expr} >= (p.birthdate + INTERVAL {int(min_age)} YEAR)::DATE")

        if max_age is not None:
            if max_age < 0 or max_age > 130:
                raise ValueError("max_age must be between 0 and 130.")
            if clean_drug is not None:
                age_ref_expr = "dm.first_drug_date"
            else:
                age_ref_expr = "CAST(? AS DATE)"
                where_params.append(ref_date)
            wheres.append(f"{age_ref_expr} <= (p.birthdate + INTERVAL {int(max_age)} YEAR)::DATE")

        # Lab observation filter (CTE)
        if clean_loinc is not None:
            obs_conditions = ["o.code = ?"]
            obs_params: list[Any] = [clean_loinc]

            if clean_unit is not None:
                obs_conditions.append("COALESCE(o.units, '') = ?")
                obs_params.append(clean_unit)

            if lab_threshold is not None:
                obs_conditions.append(f"o.value_num {lab_op} ?")
                obs_params.append(float(lab_threshold))

            if post_drug_only and clean_drug is not None:
                ctes.append(
                    f"""
                    lab_match AS (
                        SELECT DISTINCT o.anon_id
                        FROM clean_observations o
                        INNER JOIN drug_match dm ON o.anon_id = dm.anon_id
                        WHERE {' AND '.join(obs_conditions)}
                          AND o.obs_date > dm.first_drug_date
                    )
                    """.strip()
                )
            else:
                ctes.append(
                    f"""
                    lab_match AS (
                        SELECT DISTINCT o.anon_id
                        FROM clean_observations o
                        WHERE {' AND '.join(obs_conditions)}
                    )
                    """.strip()
                )
            cte_params.extend(obs_params)
            joins.append("INNER JOIN lab_match lm ON p.anon_id = lm.anon_id")

        with_clause = f"WITH {', '.join(ctes)}" if ctes else ""
        sql = f"""
            {with_clause}
            SELECT COUNT(DISTINCT p.anon_id)::BIGINT AS patient_count
            FROM clean_patients p
            {' '.join(joins)}
            WHERE {' AND '.join(wheres)}
        """
        params = cte_params + where_params

        row = con.execute(sql, params).fetchone()
        count = int(row[0]) if row and row[0] is not None else 0
    finally:
        con.close()

    if count < MIN_CELL_SIZE:
        _record_query_event(filters_applied, outcome="SUPPRESSED")
        raise PrivacyBlockedError(
            f"Small-cell suppression triggered (< {MIN_CELL_SIZE} patients)"
        )

    audit_meta = _record_query_event(filters_applied, outcome="ALLOWED")
    return {
        "status": "ALLOWED",
        "count": count,
        "min_cell_size": MIN_CELL_SIZE,
        "filters_applied": {k: v for k, v in filters_applied.items() if v is not None and v is not False},
        "row_level_data_exposed": False,
        **audit_meta,
    }


# --------------------------------------------------------------------------
# FastAPI Service
# --------------------------------------------------------------------------

app = FastAPI(
    title="ClinicalVault Privacy-Safe Query API",
    description=(
        "Aggregate-only clinical research query endpoint enforcing Rule-of-10 "
        "small-cell suppression. Never returns patient-level rows."
    ),
    version="1.0.0",
)


class CohortQueryRequest(BaseModel):
    db_path: str = Field(default=DEFAULT_DB_PATH, description="Path to clean DuckDB database")
    snomed_code: str | None = Field(default=None, description="Condition SNOMED code (e.g., 44054006)")
    drug_name: str | None = Field(default=None, description="Normalized generic drug name (e.g., metformin)")
    lab_loinc: str | None = Field(default=None, description="Observation LOINC code (e.g., 4548-4)")
    lab_op: Literal[">", ">=", "<", "<=", "="] = Field(default=">")
    lab_threshold: float | None = Field(default=None, description="Numeric threshold for lab value")
    lab_unit: str | None = Field(default=None, description="Expected unit (e.g., %)")
    min_age: int | None = Field(default=None, ge=0, le=130)
    max_age: int | None = Field(default=None, ge=0, le=130)
    post_drug_only: bool = Field(default=False, description="Require lab obs_date > first_drug_date")
    gender: str | None = Field(default=None)
    state: str | None = Field(default=None)


@app.get("/health")
def health_check() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "ClinicalVault Query API",
        "min_cell_size": MIN_CELL_SIZE,
        "db_exists": Path(DEFAULT_DB_PATH).exists(),
    }


@app.get("/metadata")
def metadata_endpoint(db_path: str = Query(default=DEFAULT_DB_PATH)) -> dict[str, Any]:
    try:
        return get_metadata(db_path)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/catalog")
def catalog_endpoint(db_path: str = Query(default=DEFAULT_DB_PATH)) -> dict[str, Any]:
    try:
        return get_safe_catalog(db_path)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/research-question")
def research_question_endpoint(db_path: str = Query(default=DEFAULT_DB_PATH)) -> dict[str, Any]:
    try:
        result = safe_patient_count(
            db_path=db_path,
            snomed_code="44054006",
            drug_name="metformin",
            lab_loinc="4548-4",
            lab_op=">",
            lab_threshold=5.7,
            lab_unit="%",
            min_age=18,
            post_drug_only=True,
        )
        return {
            "question": (
                "How many patients aged 18 or over when they started metformin, with "
                "type 2 diabetes, had at least one HbA1c above 5.7% after their first "
                "metformin date?"
            ),
            **result,
        }
    except PrivacyBlockedError as exc:
        return JSONResponse(
            status_code=403,
            content={
                "status": "BLOCKED",
                "error": "PrivacyBlockedError",
                "detail": exc.message,
                "min_cell_size": exc.min_cell_size,
            },
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/query")
def query_post(req: CohortQueryRequest) -> Any:
    try:
        return safe_patient_count(
            db_path=req.db_path,
            snomed_code=req.snomed_code,
            drug_name=req.drug_name,
            lab_loinc=req.lab_loinc,
            lab_op=req.lab_op,
            lab_threshold=req.lab_threshold,
            lab_unit=req.lab_unit,
            min_age=req.min_age,
            max_age=req.max_age,
            post_drug_only=req.post_drug_only,
            gender=req.gender,
            state=req.state,
        )
    except PrivacyBlockedError as exc:
        return JSONResponse(
            status_code=403,
            content={
                "status": "BLOCKED",
                "error": "PrivacyBlockedError",
                "detail": exc.message,
                "min_cell_size": exc.min_cell_size,
                "row_level_data_exposed": False,
            },
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/query")
def query_get(
    db_path: str = Query(default=DEFAULT_DB_PATH),
    snomed_code: str | None = Query(default=None),
    drug_name: str | None = Query(default=None),
    lab_loinc: str | None = Query(default=None),
    lab_op: str = Query(default=">"),
    lab_threshold: float | None = Query(default=None),
    lab_unit: str | None = Query(default=None),
    min_age: int | None = Query(default=None, ge=0, le=130),
    max_age: int | None = Query(default=None, ge=0, le=130),
    post_drug_only: bool = Query(default=False),
    gender: str | None = Query(default=None),
    state: str | None = Query(default=None),
) -> Any:
    try:
        return safe_patient_count(
            db_path=db_path,
            snomed_code=snomed_code,
            drug_name=drug_name,
            lab_loinc=lab_loinc,
            lab_op=lab_op,
            lab_threshold=lab_threshold,
            lab_unit=lab_unit,
            min_age=min_age,
            max_age=max_age,
            post_drug_only=post_drug_only,
            gender=gender,
            state=state,
        )
    except PrivacyBlockedError as exc:
        return JSONResponse(
            status_code=403,
            content={
                "status": "BLOCKED",
                "error": "PrivacyBlockedError",
                "detail": exc.message,
                "min_cell_size": exc.min_cell_size,
                "row_level_data_exposed": False,
            },
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
