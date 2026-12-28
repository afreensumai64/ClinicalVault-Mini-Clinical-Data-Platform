"""
ClinicalVault Governance & Researcher Console (Streamlit).

Light-mode only (#FAFAFC canvas, #7C3AED violet, #F3E8FF lilac, #0D9488 teal).
Zero emojis. Displays ETL audit metrics, primary research question proof
(with vs. without date shifting), interactive small-cell suppression testing,
and automated adverse input stress tests.
"""

from __future__ import annotations

import json
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

import pipeline
import query_api


st.set_page_config(
    page_title="ClinicalVault — Privacy-First Clinical Research Console",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Force crisp light theme (#FAFAFC background, #7C3AED violet, #F3E8FF lilac, #0D9488 teal)
st.markdown(
    """
    <style>
        .stApp {
            background-color: #FAFAFC;
            color: #18181B;
        }
        [data-testid="stSidebar"] {
            background-color: #FFFFFF;
            border-right: 1px solid #E4E4E7;
        }
        [data-testid="stHeader"] {
            background-color: #FAFAFC;
        }
        .cv-header-card {
            background: #FFFFFF;
            border: 1px solid #E4E4E7;
            border-left: 5px solid #7C3AED;
            border-radius: 10px;
            padding: 18px 22px;
            margin-bottom: 18px;
        }
        .cv-title {
            font-size: 1.55rem;
            font-weight: 700;
            color: #18181B;
            letter-spacing: -0.02em;
            margin: 0 0 4px 0;
        }
        .cv-subtitle {
            font-size: 0.92rem;
            color: #52525B;
            margin: 0;
        }
        .cv-kpi {
            background: #FFFFFF;
            border: 1px solid #E4E4E7;
            border-radius: 10px;
            padding: 14px 16px;
        }
        .cv-kpi-label {
            font-size: 0.76rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: #64748B;
            margin-bottom: 4px;
        }
        .cv-kpi-value {
            font-size: 1.55rem;
            font-weight: 700;
            color: #18181B;
            line-height: 1.2;
        }
        .cv-kpi-sub {
            font-size: 0.78rem;
            color: #64748B;
            margin-top: 3px;
        }
        .cv-lilac-card {
            background: #F3E8FF;
            border: 1px solid #DDD6FE;
            border-radius: 10px;
            padding: 18px 22px;
            margin-bottom: 16px;
        }
        .cv-teal-card {
            background: #F0FDFA;
            border: 1px solid #99F6E4;
            border-radius: 10px;
            padding: 16px 20px;
            margin-bottom: 14px;
        }
        .cv-blocked-card {
            background: #F3E8FF;
            border: 1px solid #C4B5FD;
            border-left: 5px solid #7C3AED;
            border-radius: 10px;
            padding: 16px 20px;
            margin-bottom: 14px;
        }
        .cv-badge {
            display: inline-block;
            font-size: 0.72rem;
            font-weight: 700;
            letter-spacing: 0.05em;
            text-transform: uppercase;
            padding: 3px 9px;
            border-radius: 999px;
            margin-right: 6px;
        }
        .cv-badge-violet {
            background: #F3E8FF;
            color: #6D28D9;
            border: 1px solid #DDD6FE;
        }
        .cv-badge-teal {
            background: #CCFBF1;
            color: #0F766E;
            border: 1px solid #99F6E4;
        }
        .cv-badge-slate {
            background: #F1F5F9;
            color: #334155;
            border: 1px solid #CBD5E1;
        }
        .cv-section-title {
            font-size: 1.05rem;
            font-weight: 700;
            color: #18181B;
            margin: 14px 0 8px 0;
        }
        div[data-testid="stTabs"] button {
            color: #475569;
            font-weight: 600;
        }
        div[data-testid="stTabs"] button[aria-selected="true"] {
            color: #7C3AED;
            border-bottom-color: #7C3AED;
        }
        div.stButton > button[kind="primary"] {
            background-color: #7C3AED;
            border-color: #7C3AED;
            color: #FFFFFF;
        }
        div.stButton > button[kind="primary"]:hover {
            background-color: #6D28D9;
            border-color: #6D28D9;
            color: #FFFFFF;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


def _render_kpi(label: str, value: str, sub: str = "") -> None:
    sub_html = f"<div class='cv-kpi-sub'>{sub}</div>" if sub else ""
    st.markdown(
        f"""
        <div class="cv-kpi">
            <div class="cv-kpi-label">{label}</div>
            <div class="cv-kpi-value">{value}</div>
            {sub_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def _load_db_audit(db_path: str) -> dict | None:
    path = Path(db_path)
    if not path.exists():
        return None
    con = duckdb.connect(str(path), read_only=True)
    try:
        meta = dict(con.execute("SELECT key, value FROM pipeline_metadata").fetchall())
        rej_summary = con.execute(
            "SELECT source_file, rule_code, rejected_rows, sample_reason FROM rejection_summary"
        ).df()
        rej_samples = con.execute(
            """
            SELECT id, source_file, source_row, rule_code, reason, raw_snippet
            FROM rejections
            ORDER BY id
            LIMIT 100
            """
        ).df()
        pat_cols = [r[0] for r in con.execute("DESCRIBE clean_patients").fetchall()]
        cond_cols = [r[0] for r in con.execute("DESCRIBE clean_conditions").fetchall()]
        med_cols = [r[0] for r in con.execute("DESCRIBE clean_medications").fetchall()]
        obs_cols = [r[0] for r in con.execute("DESCRIBE clean_observations").fetchall()]
    finally:
        con.close()
    return {
        "meta": meta,
        "rej_summary": rej_summary,
        "rej_samples": rej_samples,
        "schemas": {
            "clean_patients": pat_cols,
            "clean_conditions": cond_cols,
            "clean_medications": med_cols,
            "clean_observations": obs_cols,
        },
    }


# --------------------------------------------------------------------------
# Sidebar Controls
# --------------------------------------------------------------------------

with st.sidebar:
    st.markdown(
        """
        <div style="margin-bottom: 12px;">
            <div style="font-size:1.15rem; font-weight:700; color:#18181B; letter-spacing:-0.02em;">ClinicalVault</div>
            <div style="font-size:0.78rem; color:#64748B;">Privacy-First Clinical ETL & Query Platform</div>
        </div>
        <div style="margin-bottom: 14px;">
            <span class="cv-badge cv-badge-violet">RULE OF 10</span>
            <span class="cv-badge cv-badge-teal">HMAC-SHA256</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    db_path_input = st.text_input("Clean DuckDB Path", value=pipeline.DEFAULT_DB_PATH)
    data_dir_input = st.text_input(
        "Raw CSV Folder Path (optional)",
        value="",
        placeholder="e.g. ./coherent-clinical-data-csv",
    )
    shift_dates_opt = st.checkbox("Enable per-patient date shifting (-180 to +180d)", value=True)
    run_btn = st.button("Run ETL Pipeline", type="primary", use_container_width=True)

    if run_btn:
        if not data_dir_input.strip():
            st.error("Enter a valid folder path containing the 4 input CSV files.")
        else:
            try:
                with st.spinner("Running DuckDB ETL, validation, and de-identification..."):
                    pipeline.run_pipeline(
                        data_dir=data_dir_input.strip(),
                        db_path=db_path_input.strip() or pipeline.DEFAULT_DB_PATH,
                        shift_dates=shift_dates_opt,
                        verbose=False,
                    )
                st.success("Pipeline completed successfully.")
                st.rerun()
            except Exception as exc:
                st.error(f"Pipeline error: {exc}")

    st.markdown("---")
    st.markdown(
        """
        <div style="font-size:0.76rem; color:#64748B; line-height:1.5;">
            <strong>Privacy Controls Active</strong><br>
            - Direct PII dropped on ingest<br>
            - HMAC-SHA256 pseudonymous IDs<br>
            - Consistent patient date shifting<br>
            - Small-cell suppression (&lt; 10)<br>
            - Aggregate-only query API
        </div>
        """,
        unsafe_allow_html=True,
    )


# --------------------------------------------------------------------------
# Page Header
# --------------------------------------------------------------------------

st.markdown(
    """
    <div class="cv-header-card">
        <div class="cv-title">ClinicalVault Governance & Researcher Console</div>
        <div class="cv-subtitle">
            Automated DuckDB clinical ETL, explicit rejection auditing, HMAC-SHA256 de-identification,
            date-shift invariance verification, and Rule-of-10 privacy-safe research queries.
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

audit_data = _load_db_audit(db_path_input.strip() or pipeline.DEFAULT_DB_PATH)

tab_audit, tab_rq, tab_query, tab_adverse = st.tabs(
    [
        "1. Pipeline Run & Data Cleaning Audit",
        "2. Primary Research Question",
        "3. Researcher Safe Query Console",
        "4. Adverse Input Stress Tests",
    ]
)


# --------------------------------------------------------------------------
# TAB 1: Pipeline Run & Data Cleaning Audit
# --------------------------------------------------------------------------

with tab_audit:
    if audit_data is None:
        st.info(
            "No clean database found yet. Enter a CSV folder path in the sidebar and click "
            "'Run ETL Pipeline', or execute `python pipeline.py --data-dir <path>` from the CLI."
        )
    else:
        meta = audit_data["meta"]
        total_raw = int(meta.get("total_raw_rows", 0))
        total_clean = int(meta.get("total_clean_rows", 0))
        total_rej = int(meta.get("total_rejected_rows", 0))
        clean_pct = (total_clean / total_raw * 100.0) if total_raw else 0.0
        rej_pct = (total_rej / total_raw * 100.0) if total_raw else 0.0

        c1, c2, c3, c4 = st.columns(4)
        with c1:
            _render_kpi("Total Raw Rows", f"{total_raw:,}", f"Source: {meta.get('data_dir_name', 'n/a')}")
        with c2:
            _render_kpi("Clean Rows Retained", f"{total_clean:,}", f"{clean_pct:.2f}% passed all rules")
        with c3:
            _render_kpi("Rows Rejected & Logged", f"{total_rej:,}", f"{rej_pct:.2f}% audited in rejections")
        with c4:
            rss_val = meta.get("rss_mb", "0")
            _render_kpi(
                "ETL Runtime",
                f"{meta.get('runtime_seconds', '0')} s",
                f"Process RSS: {rss_val} MB",
            )

        st.markdown("<div class='cv-section-title'>Source File Accounting</div>", unsafe_allow_html=True)
        accounting_rows = []
        for label, prefix in [
            ("patients.csv", "patients"),
            ("conditions.csv", "conditions"),
            ("medications.csv", "medications"),
            ("observations.csv", "observations"),
        ]:
            raw_n = int(meta.get(f"{prefix}_raw", 0))
            clean_n = int(meta.get(f"{prefix}_clean", 0))
            rej_n = int(meta.get(f"{prefix}_rejected", 0))
            accounting_rows.append(
                {
                    "Source File": label,
                    "Raw Rows": raw_n,
                    "Clean Rows": clean_n,
                    "Rejected Rows": rej_n,
                    "Exact Match (Raw = Clean + Rejected)": "PASS" if raw_n == clean_n + rej_n else "FAIL",
                    "Retention %": round(clean_n / raw_n * 100.0, 2) if raw_n else 0.0,
                }
            )
        st.dataframe(pd.DataFrame(accounting_rows), use_container_width=True, hide_index=True)

        st.markdown("<div class='cv-section-title'>Rejections by Validation Rule</div>", unsafe_allow_html=True)
        rej_summary_df = audit_data["rej_summary"]
        if rej_summary_df.empty:
            st.success("Zero rows were rejected in this run.")
        else:
            col_tbl, col_chart = st.columns([1.25, 1])
            with col_tbl:
                st.dataframe(rej_summary_df, use_container_width=True, hide_index=True)
            with col_chart:
                chart = (
                    alt.Chart(rej_summary_df)
                    .mark_bar(cornerRadiusEnd=4)
                    .encode(
                        x=alt.X("rejected_rows:Q", title="Rejected Rows"),
                        y=alt.Y("rule_code:N", sort="-x", title="Validation Rule"),
                        color=alt.Color(
                            "source_file:N",
                            scale=alt.Scale(
                                range=["#7C3AED", "#0D9488", "#A78BFA", "#14B8A6"]
                            ),
                            legend=alt.Legend(title="Source File", orient="bottom"),
                        ),
                        tooltip=["source_file", "rule_code", "rejected_rows", "sample_reason"],
                    )
                    .properties(height=270, background="#FFFFFF")
                    .configure_axis(labelColor="#334155", titleColor="#334155", gridColor="#F1F5F9")
                    .configure_view(stroke="#E4E4E7")
                )
                st.altair_chart(chart, use_container_width=True)

        with st.expander("View De-identification & Dropped PII Column Audit", expanded=False):
            st.markdown(
                f"""
                - **Pseudonymization:** `{meta.get('pseudonym_algorithm', 'HMAC-SHA256')}`
                - **Date Shifting:** `{meta.get('date_shift_range', 'n/a')}`
                - **Dropped PII Columns from `patients.csv`:** `{meta.get('pii_columns_dropped', 'none')}`
                - **Executed (UTC):** `{meta.get('executed_at_utc', 'n/a')}`
                """
            )
            schema_rows = [
                {"Clean Table": tbl, "Retained Columns": ", ".join(cols)}
                for tbl, cols in audit_data["schemas"].items()
            ]
            st.dataframe(pd.DataFrame(schema_rows), use_container_width=True, hide_index=True)

        with st.expander("Inspect Redacted Rejection Audit Log Sample (first 100 rows)", expanded=False):
            st.dataframe(audit_data["rej_samples"], use_container_width=True, hide_index=True)


# --------------------------------------------------------------------------
# TAB 2: Primary Research Question
# --------------------------------------------------------------------------

with tab_rq:
    st.markdown(
        """
        <div class="cv-lilac-card">
            <span class="cv-badge cv-badge-violet">PRIMARY RESEARCH QUESTION</span>
            <div style="font-size:1.05rem; font-weight:600; color:#18181B; margin-top:8px;">
                How many patients aged 18 or over when they started metformin, with type 2 diabetes,
                had at least one HbA1c above 5.7% after their first metformin date?
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if audit_data is None:
        st.info("Run the ETL pipeline first to compute the research question from the clean database.")
    else:
        rq = pipeline.solve_research_question(db_path_input.strip() or pipeline.DEFAULT_DB_PATH)
        match_badge = (
            "<span class='cv-badge cv-badge-teal'>INVARIANT VERIFIED (DELTA = 0)</span>"
            if rq["counts_match"]
            else f"<span class='cv-badge cv-badge-violet'>DELTA = {rq['delta']}</span>"
        )

        col_main, col_proof = st.columns([1, 1.35])
        with col_main:
            st.markdown(
                f"""
                <div class="cv-kpi" style="border-left: 5px solid #0D9488; padding: 22px;">
                    <div class="cv-kpi-label">Qualifying Cohort Count</div>
                    <div style="font-size: 3rem; font-weight: 800; color: #0D9488; line-height: 1.1; margin: 6px 0;">
                        {rq['answer_count']:,}
                    </div>
                    <div class="cv-kpi-sub">
                        Distinct pseudonymous patients meeting all four clinical criteria.
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        with col_proof:
            st.markdown(
                f"""
                <div class="cv-teal-card">
                    <div style="margin-bottom:8px;">
                        <span class="cv-badge cv-badge-slate">DATE-SHIFTING PROOF</span>
                        {match_badge}
                    </div>
                    <div style="display:flex; gap:28px; margin-top:8px;">
                        <div>
                            <div class="cv-kpi-label">Without Date Shifting</div>
                            <div style="font-size:1.7rem; font-weight:700; color:#18181B;">{rq['unshifted_count']:,}</div>
                        </div>
                        <div>
                            <div class="cv-kpi-label">With Per-Patient Shift (-180..+180d)</div>
                            <div style="font-size:1.7rem; font-weight:700; color:#7C3AED;">{rq['shifted_count']:,}</div>
                        </div>
                        <div>
                            <div class="cv-kpi-label">Difference</div>
                            <div style="font-size:1.7rem; font-weight:700; color:#0D9488;">{rq['delta']}</div>
                        </div>
                    </div>
                    <div style="font-size:0.82rem; color:#334155; margin-top:10px;">
                        Each patient receives one deterministic HMAC-derived offset applied identically to
                        BIRTHDATE, conditions, medications, and observations. Relative intervals stay intact
                        while true calendar dates are obscured.
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.markdown("<div class='cv-section-title'>Clinical Cohort Funnel</div>", unsafe_allow_html=True)
        funnel_df = pd.DataFrame(
            [
                {"Stage": "1. Type 2 Diabetes (SNOMED 44054006)", "Patients": rq["diabetes_patients"]},
                {"Stage": "2. Any Metformin Exposure", "Patients": rq["metformin_patients"]},
                {"Stage": "3. Adult (18+) T2D + Metformin", "Patients": rq["adult_diabetes_metformin_patients"]},
                {"Stage": "4. HbA1c > 5.7% Strictly After First Metformin", "Patients": rq["answer_count"]},
            ]
        )
        c_ftbl, c_fchart = st.columns([1, 1.2])
        with c_ftbl:
            st.dataframe(funnel_df, use_container_width=True, hide_index=True)
        with c_fchart:
            fchart = (
                alt.Chart(funnel_df)
                .mark_bar(cornerRadiusEnd=5, color="#7C3AED")
                .encode(
                    x=alt.X("Patients:Q", title="Distinct Patients"),
                    y=alt.Y("Stage:N", sort=None, title=""),
                    tooltip=["Stage", "Patients"],
                )
                .properties(height=230, background="#FFFFFF")
                .configure_axis(labelColor="#334155", titleColor="#334155", gridColor="#F1F5F9")
                .configure_view(stroke="#E4E4E7")
            )
            st.altair_chart(fchart, use_container_width=True)

        st.markdown("<div class='cv-section-title'>Exact Clinical Definitions Applied</div>", unsafe_allow_html=True)
        st.markdown(
            """
            - **Type 2 Diabetes:** `clean_conditions.code = '44054006'` (any diagnosis date).
            - **First Metformin Date:** `MIN(clean_medications.start_date)` where `normalized_drug = 'metformin'`.
            - **Age 18+ Rule:** `first_metformin_date >= (birthdate + INTERVAL 18 YEAR)::DATE`.
            - **HbA1c Rule:** `clean_observations.code = '4548-4'`, `units = '%'`, `value_num > 5.7`, and `obs_date > first_metformin_date` (strictly later calendar day).
            """
        )


# --------------------------------------------------------------------------
# TAB 3: Researcher Safe Query Console
# --------------------------------------------------------------------------

with tab_query:
    st.markdown(
        """
        <div style="margin-bottom:10px;">
            <span class="cv-badge cv-badge-violet">RULE OF 10 ENFORCED</span>
            <span class="cv-badge cv-badge-slate">AGGREGATE ONLY</span>
            <span style="font-size:0.9rem; color:#475569;">
                Any cohort returning fewer than 10 distinct patients is blocked with HTTP 403 semantics.
                Zero patient IDs or row-level records are ever returned.
            </span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if audit_data is None:
        st.info("Run the ETL pipeline first to enable privacy-safe cohort querying.")
    else:
        safe_db_path = db_path_input.strip() or pipeline.DEFAULT_DB_PATH
        catalog = query_api.get_safe_catalog(safe_db_path)

        st.caption(
            f"Safe dropdown catalog lists only codes/drugs/labs with >= {query_api.MIN_CELL_SIZE} patients. "
            "Use the custom text fields to test narrow or rare cohorts (< 10 suppression)."
        )

        col_f1, col_f2, col_f3 = st.columns(3)
        with col_f1:
            cond_opts = [""] + [f"{c['code']} | {c['description']}" for c in catalog["conditions"]]
            selected_cond = st.selectbox("Condition (Catalog >= 10)", options=cond_opts, index=0)
            custom_snomed = st.text_input(
                "Or Custom SNOMED Code",
                value="",
                placeholder="e.g. 44054006 or 999999001",
            )
        with col_f2:
            drug_opts = [""] + [d["normalized_drug"] for d in catalog["drugs"]]
            selected_drug = st.selectbox("Normalized Drug (Catalog >= 10)", options=drug_opts, index=0)
            custom_drug = st.text_input("Or Custom Drug Substring", value="", placeholder="e.g. metformin")
        with col_f3:
            lab_opts = [""] + [f"{l['code']} | {l['description']}" for l in catalog["labs"]]
            selected_lab = st.selectbox("Lab Test (Catalog >= 10)", options=lab_opts, index=0)
            custom_lab = st.text_input("Or Custom LOINC Code", value="", placeholder="e.g. 4548-4")

        col_l1, col_l2, col_l3, col_l4 = st.columns(4)
        with col_l1:
            lab_op = st.selectbox("Lab Operator", options=[">", ">=", "<", "<=", "="], index=0)
        with col_l2:
            use_threshold = st.checkbox("Apply Lab Threshold", value=False)
            lab_threshold = st.number_input("Threshold Value", value=5.7, step=0.1, disabled=not use_threshold)
        with col_l3:
            lab_unit = st.text_input("Lab Unit (optional)", value="", placeholder="e.g. %")
        with col_l4:
            post_drug_only = st.checkbox("Obs date > first drug date", value=False)

        col_d1, col_d2, col_d3, col_d4 = st.columns(4)
        with col_d1:
            use_min_age = st.checkbox("Apply Min Age", value=False)
            min_age = st.number_input("Min Age (years)", min_value=0, max_value=130, value=18, disabled=not use_min_age)
        with col_d2:
            use_max_age = st.checkbox("Apply Max Age", value=False)
            max_age = st.number_input("Max Age (years)", min_value=0, max_value=130, value=90, disabled=not use_max_age)
        with col_d3:
            gender_filter = st.selectbox("Gender (optional)", options=["", "M", "F"], index=0)
        with col_d4:
            state_filter = st.text_input("State (optional)", value="", placeholder="e.g. MA")

        q_col1, q_col2 = st.columns([1, 1])
        with q_col1:
            run_custom_query = st.button("Execute Safe Query", type="primary", use_container_width=True)
        with q_col2:
            test_rare_query = st.button("Test Suppression (< 10 Rare Code)", use_container_width=True)

        if test_rare_query:
            try:
                res = query_api.safe_patient_count(db_path=safe_db_path, snomed_code="999999001")
                st.json(res)
            except query_api.PrivacyBlockedError as exc:
                st.markdown(
                    f"""
                    <div class="cv-blocked-card">
                        <span class="cv-badge cv-badge-violet">HTTP 403 BLOCKED</span>
                        <div style="font-size:1.05rem; font-weight:700; color:#5B21B6; margin-top:6px;">
                            {exc.message}
                        </div>
                        <div style="font-size:0.86rem; color:#475569; margin-top:4px;">
                            Query targeted SNOMED <code>999999001</code>. Exact count is intentionally withheld
                            to prevent membership inference and re-identification of individuals in small cells.
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

        if run_custom_query:
            snomed_val = custom_snomed.strip() or (selected_cond.split(" | ")[0] if selected_cond else None)
            drug_val = custom_drug.strip() or (selected_drug or None)
            lab_val = custom_lab.strip() or (selected_lab.split(" | ")[0] if selected_lab else None)
            try:
                res = query_api.safe_patient_count(
                    db_path=safe_db_path,
                    snomed_code=snomed_val,
                    drug_name=drug_val,
                    lab_loinc=lab_val,
                    lab_op=lab_op,
                    lab_threshold=float(lab_threshold) if (use_threshold and lab_val) else None,
                    lab_unit=lab_unit.strip() or None,
                    min_age=int(min_age) if use_min_age else None,
                    max_age=int(max_age) if use_max_age else None,
                    post_drug_only=post_drug_only,
                    gender=gender_filter or None,
                    state=state_filter.strip() or None,
                )
                st.markdown(
                    f"""
                    <div class="cv-teal-card">
                        <span class="cv-badge cv-badge-teal">HTTP 200 ALLOWED</span>
                        <div style="font-size:2rem; font-weight:800; color:#0F766E; margin-top:6px;">
                            {res['count']:,} patients
                        </div>
                        <div style="font-size:0.84rem; color:#334155;">
                            Aggregate count satisfies Rule of 10 (&gt;= {res['min_cell_size']}).
                            Zero row-level records exposed.
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                if res.get("differencing_risk_notice"):
                    st.info(res["differencing_risk_notice"])
                with st.expander("API JSON Response Payload", expanded=False):
                    st.code(json.dumps(res, indent=2), language="json")
            except query_api.PrivacyBlockedError as exc:
                st.markdown(
                    f"""
                    <div class="cv-blocked-card">
                        <span class="cv-badge cv-badge-violet">HTTP 403 BLOCKED</span>
                        <div style="font-size:1.05rem; font-weight:700; color:#5B21B6; margin-top:6px;">
                            {exc.message}
                        </div>
                        <div style="font-size:0.86rem; color:#475569; margin-top:4px;">
                            Suppressing both non-zero rare counts (1-9) and zero counts (0) prevents
                            differencing and absence-inference attacks.
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
            except ValueError as exc:
                st.error(f"Invalid query parameters: {exc}")

        st.caption(
            f"Session query count: {query_api.get_query_history_count()} "
            f"(differencing notice activates at {query_api.DIFFERENCING_WARN_THRESHOLD}+ sequential queries)."
        )


# --------------------------------------------------------------------------
# TAB 4: Adverse Input Stress Tests
# --------------------------------------------------------------------------

with tab_adverse:
    st.markdown(
        """
        <div style="margin-bottom:12px;">
            <span class="cv-badge cv-badge-violet">BREAK YOUR OWN PIPELINE</span>
            <span style="font-size:0.9rem; color:#475569;">
                Generates an isolated temporary dataset containing synthetic poisoned records
                (wrong HbA1c units, impossible dates, orphan patient IDs, non-numeric values,
                duplicates) and executes a narrow query (&lt; 10 patients) to verify every safeguard holds.
            </span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if st.button("Run Adverse Input Test Suite", type="primary"):
        with st.spinner("Running 8 automated adverse input and privacy tests..."):
            st.session_state["adverse_results"] = pipeline.run_adverse_input_tests()

    results = st.session_state.get("adverse_results")
    if results:
        passed_n = sum(1 for r in results if r["passed"])
        total_n = len(results)
        badge_cls = "cv-badge-teal" if passed_n == total_n else "cv-badge-violet"
        st.markdown(
            f"""
            <div class="cv-teal-card">
                <span class="cv-badge {badge_cls}">{passed_n}/{total_n} PASSED</span>
                <span style="font-size:0.95rem; font-weight:600; color:#18181B;">
                    Automated adverse stress suite completed in an isolated temp workspace.
                </span>
            </div>
            """,
            unsafe_allow_html=True,
        )
        display_df = pd.DataFrame(
            [
                {
                    "ID": r["test_id"],
                    "Status": "PASS" if r["passed"] else "FAIL",
                    "Test Case": r["name"],
                    "Expected": r["expected"],
                    "Actual": r["actual"],
                }
                for r in results
            ]
        )
        st.dataframe(display_df, use_container_width=True, hide_index=True)
    else:
        st.info("Click 'Run Adverse Input Test Suite' to execute live verification.")
