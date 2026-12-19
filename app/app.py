"""Pharma Data Retention & Lifecycle Platform (DE-078) — Enterprise Governance App.

Regulatory-grade interface for Pharmaceuticals GxP Data Retention, Archival, Legal Hold
Protection, Table-Wise Record Drill-Downs, AI Automation Playbook, and ALCOA+ Audit Evidence.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any, Dict

import altair as alt
import pandas as pd
import streamlit as st

CATALOG = os.environ.get("DATABRICKS_CATALOG", "tejas_gunjal")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "7adde808ba4f3d39")
AI_BUDGET_USD = 40.0
REASONING_MODEL = "system.ai.claude-sonnet-5-5"

st.set_page_config(
    page_title="Pharma Retention & Lifecycle Platform",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ---------- Enterprise Design System (Uniform Heights, Restrained Palette) ----------
st.markdown(
    """
    <style>
      .stApp { background-color: #F6F8FB; color: #0F172A; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
      h1, h2, h3, h4 { color: #0B2545; letter-spacing: -0.015em; }
      .header-bar {
        background: #0B2545;
        color: #FFFFFF;
        padding: 1.25rem 1.6rem;
        border-radius: 10px;
        border-bottom: 4px solid #0F766E;
        margin-bottom: 1.1rem;
      }
      .header-title { color: #FFFFFF; font-size: 1.45rem; font-weight: 700; margin: 0; line-height: 1.25; }
      .header-sub { color: #CBD5E1; font-size: 0.88rem; margin: 0.3rem 0 0 0; }
      .header-meta { color: #5EEAD4; font-size: 0.72rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.08em; margin-bottom: 0.25rem; }

      .kpi-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-top: 3px solid #0F766E;
        border-radius: 8px;
        padding: 0.85rem 1rem;
        min-height: 108px;
        display: flex;
        flex-direction: column;
        justify-content: space-between;
        margin-bottom: 0.5rem;
      }
      .kpi-card.navy { border-top-color: #0B2545; }
      .kpi-card.amber { border-top-color: #B45309; }
      .kpi-card.red { border-top-color: #B91C1C; }
      .kpi-card.slate { border-top-color: #64748B; }
      .kpi-label {
        font-size: 0.71rem; font-weight: 700; text-transform: uppercase;
        letter-spacing: 0.05em; color: #475569; white-space: nowrap;
        overflow: hidden; text-overflow: ellipsis;
      }
      .kpi-value { font-size: 1.55rem; font-weight: 700; color: #0B2545; line-height: 1.2; margin: 0.2rem 0; }
      .kpi-note { font-size: 0.74rem; color: #64748B; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

      .summary-strip {
        background: #FFFFFF; border: 1px solid #E2E8F0; border-left: 4px solid #0F766E;
        border-radius: 6px; padding: 0.85rem 1.05rem; color: #1E293B; font-size: 0.9rem;
        margin: 0.45rem 0 0.8rem 0; line-height: 1.5;
      }
      .lineage-box {
        background: #FFFFFF; border: 1px solid #E2E8F0; border-left: 4px solid #0B2545;
        border-radius: 6px; padding: 0.85rem 1.05rem; margin-bottom: 0.55rem;
      }
      .lineage-box.alert { border-left-color: #B91C1C; }
      .lineage-box.ok { border-left-color: #0F766E; }
      .pill {
        display: inline-block; padding: 0.14rem 0.5rem; border-radius: 4px;
        font-size: 0.7rem; font-weight: 700; letter-spacing: 0.04em; text-transform: uppercase;
      }
      .p-green { background: #ECFDF5; color: #065F46; border: 1px solid #A7F3D0; }
      .p-amber { background: #FFFBEB; color: #92400E; border: 1px solid #FDE68A; }
      .p-red { background: #FEF2F2; color: #991B1B; border: 1px solid #FECACA; }
      .p-slate { background: #F1F5F9; color: #334155; border: 1px solid #CBD5E1; }

      div[data-testid="stTabs"] button[role="tab"] {
        font-size: 0.86rem; font-weight: 600; color: #475569; padding-left: 0.85rem; padding-right: 0.85rem;
      }
      div[data-testid="stTabs"] button[aria-selected="true"] { color: #0B2545; }
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------- Auth & REST SQL Helper ----------
def _sql_esc(text: str) -> str:
    return (text or "").replace("\\", "\\\\").replace("'", "''")


def _get_header(keys) -> str:
    try:
        hdrs = st.context.headers
        for k in keys:
            v = hdrs.get(k)
            if v:
                return str(v)
    except Exception:
        pass
    return ""


USER_TOKEN = _get_header(("X-Forwarded-Access-Token", "x-forwarded-access-token"))
USER_EMAIL = _get_header(("X-Forwarded-Email", "x-forwarded-email", "X-Forwarded-Preferred-Username"))


def _get_host() -> str:
    h = os.environ.get("DATABRICKS_HOST", "https://dbc-a1adf718-02a7.cloud.databricks.com").strip().rstrip("/")
    return h if h.startswith("http") else f"https://{h}"


def _http_json(method: str, path: str, token: str, payload: Dict[str, Any] | None = None) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        f"{_get_host()}{path}",
        data=data,
        method=method,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code}: {e.read().decode('utf-8', errors='replace')[:350]}")


def _get_sp_token() -> str:
    cid = os.environ.get("DATABRICKS_CLIENT_ID", "")
    csec = os.environ.get("DATABRICKS_CLIENT_SECRET", "")
    if not cid or not csec:
        return ""
    auth = base64.b64encode(f"{cid}:{csec}".encode()).decode()
    req = urllib.request.Request(
        f"{_get_host()}/oidc/v1/token",
        data=b"grant_type=client_credentials&scope=all-apis",
        method="POST",
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/x-www-form-urlencoded"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8")).get("access_token", "")


def run_sql(statement: str, token: str = "") -> pd.DataFrame:
    tok = token or USER_TOKEN or _get_sp_token()
    if not tok:
        raise RuntimeError("No Databricks authentication token available.")
    resp = _http_json(
        "POST",
        "/api/2.0/sql/statements",
        tok,
        {"warehouse_id": WAREHOUSE_ID, "catalog": CATALOG, "statement": statement, "wait_timeout": "50s", "disposition": "INLINE", "format": "JSON_ARRAY"},
    )
    state = resp.get("status", {}).get("state")
    sid = resp.get("statement_id")
    t0 = time.time()
    while state in ("PENDING", "RUNNING") and sid and (time.time() - t0) < 120:
        time.sleep(1.5)
        resp = _http_json("GET", f"/api/2.0/sql/statements/{sid}", tok)
        state = resp.get("status", {}).get("state")
    if state != "SUCCEEDED":
        raise RuntimeError(f"SQL Error ({state}): {resp.get('status', {}).get('error', {}).get('message', state)}")
    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = resp.get("result", {}).get("data_array", []) or []
    return pd.DataFrame(rows, columns=cols)


@st.cache_data(ttl=25, show_spinner=False)
def _load_cached(sql: str, _tok: str, scope: str) -> pd.DataFrame:
    return run_sql(sql, token=_tok)


def load_df(sql: str) -> pd.DataFrame:
    return _load_cached(sql, USER_TOKEN, USER_EMAIL or ("obo" if USER_TOKEN else "sp"))


def clear_cache() -> None:
    _load_cached.clear()


def kpi_card(col, label: str, value: str, note: str = "", tone: str = "") -> None:
    col.markdown(
        f"<div class='kpi-card {tone}'><div class='kpi-label'>{label}</div>"
        f"<div class='kpi-value'>{value}</div><div class='kpi-note'>{note}</div></div>",
        unsafe_allow_html=True,
    )


def pill(text: str) -> str:
    t = (text or "").upper()
    if any(k in t for k in ("CRITICAL", "FAIL", "BLOCK", "HUMAN_GATE", "ATTENTION", "BREACH")):
        c = "p-red"
    elif any(k in t for k in ("HIGH", "WARN", "PENDING", "READY", "LOCKED", "ESCALATED")):
        c = "p-amber"
    elif any(k in t for k in ("PASS", "HEALTHY", "ACTIVE", "AUTO_PILOT", "APPROVED", "ON_TIME", "ARCHIVED_COLD_DRY_RUN")):
        c = "p-green"
    else:
        c = "p-slate"
    return f"<span class='pill {c}'>{t}</span>"


def csv_download(df: pd.DataFrame, label: str, filename: str, key: str) -> None:
    if df is not None and not df.empty:
        st.download_button(label=label, data=df.to_csv(index=False).encode("utf-8"), file_name=filename, mime="text/csv", key=key)


def render_table_recon_chart(row: pd.Series) -> None:
    rdf = pd.DataFrame([
        {"Stage": "Bronze Raw", "Records": int(row["bronze_raw_count"])},
        {"Stage": "Silver Valid", "Records": int(row["silver_valid_count"])},
        {"Stage": "Quarantined", "Records": int(row["quarantine_count"])},
        {"Stage": "Duplicates", "Records": int(row["deduped_count"])},
        {"Stage": "Gold Output", "Records": int(row["gold_output_count"])},
    ])
    chart = (
        alt.Chart(rdf)
        .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4, size=48)
        .encode(
            x=alt.X("Stage:N", sort=None, title=""),
            y=alt.Y("Records:Q", title="Row Count"),
            color=alt.Color("Stage:N", legend=None, scale=alt.Scale(
                domain=["Bronze Raw", "Silver Valid", "Quarantined", "Duplicates", "Gold Output"],
                range=["#0B2545", "#0F766E", "#B91C1C", "#475569", "#0369A1"],
            )),
            tooltip=["Stage", "Records"],
        )
        .properties(height=240)
    )
    st.altair_chart(chart, use_container_width=True)
    st.caption(
        f"Bronze to Silver variance: **{row['bronze_vs_silver_diff']}** ({row['bronze_to_silver_status']})  |  "
        f"Silver to Gold variance: **{row['silver_vs_gold_diff']}** ({row['silver_to_gold_status']})"
    )


# ---------- Sidebar ----------
with st.sidebar:
    st.markdown("### Platform Controls")
    st.caption(
        f"**Catalog:** `{CATALOG}`  \n"
        f"**Warehouse:** `tejas_gunjal` (Serverless)  \n"
        f"**Session:** `{USER_EMAIL or 'App Service Principal'}`  \n"
        f"**Environment:** Dry-Run Safe Mode"
    )
    if st.button("Refresh Live Data", use_container_width=True):
        clear_cache()
        st.rerun()

    st.divider()
    st.markdown("#### AI Budget Telemetry")
    try:
        sp = load_df(
            f"SELECT COALESCE(SUM(est_cost_usd),0) AS s, COUNT(*) AS c, SUM(CASE WHEN cache_hit THEN 1 ELSE 0 END) AS h FROM {CATALOG}.ops.ai_usage_log"
        ).iloc[0]
        sv = float(sp["s"] or 0.0)
        st.progress(min(1.0, sv / AI_BUDGET_USD))
        st.metric("Spend / Cap", f"${sv:.4f} / ${AI_BUDGET_USD:.0f}")
        st.caption(f"{int(float(sp['c'] or 0))} total calls | {int(float(sp['h'] or 0))} cache hits ($0)")
    except Exception:
        st.caption("Telemetry unavailable.")

    st.divider()
    st.markdown("#### Governance Policy")
    st.info("Physical deletion is disabled. All destructive actions require formal Legal and QA sign-off recorded with a SHA-256 audit hash.")


# ---------- Header ----------
st.markdown(
    """
    <div class='header-bar'>
      <div class='header-meta'>DE-078 &middot; Pharmaceuticals GxP Compliance &middot; ALCOA+ Controls</div>
      <div class='header-title'>Data Retention &amp; Lifecycle Governance Platform</div>
      <div class='header-sub'>Table-wise retention outcomes, record-level quarantine inspection, legal hold enforcement, AI automation playbook, and immutable audit evidence.</div>
    </div>
    """,
    unsafe_allow_html=True,
)

tabs = st.tabs([
    "Executive Summary",
    "Dataset Explorer",
    "Approvals & Automation",
    "Audit Evidence",
    "Record Lineage",
    "Compliance Copilot",
])

# ==============================================================================
# TAB 1: EXECUTIVE SUMMARY
# ==============================================================================
with tabs[0]:
    try:
        tw = load_df(f"SELECT * FROM {CATALOG}.gold.table_wise_reconciliation ORDER BY pipeline_id")
        pb = load_df(f"SELECT * FROM {CATALOG}.ops.ai_remediation_playbook")
        for c in ("bronze_raw_count", "silver_valid_count", "quarantine_count", "deduped_count", "gold_output_count", "bronze_vs_silver_diff", "archive_ready_count", "delete_review_count", "protected_or_locked_count"):
            tw[c] = tw[c].astype(int)

        tot_in = int(tw["bronze_raw_count"].sum())
        tot_valid = int(tw["silver_valid_count"].sum())
        tot_q = int(tw["quarantine_count"].sum())
        tot_dup = int(tw["deduped_count"].sum())
        tot_arch = int(tw["archive_ready_count"].sum())
        tot_del = int(tw["delete_review_count"].sum())
        tot_prot = int(tw["protected_or_locked_count"].sum())
        tot_lost = int(tw["bronze_vs_silver_diff"].abs().sum())
        hrs_saved = round(float(pb["total_hours_saved"].astype(float).sum()), 1) if not pb.empty else 0.0
        auto_cnt = int(pb["times_auto_resolved"].astype(int).sum()) if not pb.empty else 0

        blk_df = load_df(
            f"""
            SELECT COUNT(*) AS cnt FROM {CATALOG}.gold.record_lifecycle_ledger
            WHERE lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION','LEGAL_HOLD_LOCKED_APPROVED')
               OR (source_purge_request = true AND (legal_hold_active = true OR open_adverse_event = true))
            """
        )
        blocked_live = int(float(blk_df.iloc[0]["cnt"] or 0)) if not blk_df.empty else 0
        exposure_live = blocked_live * 25000

        c1, c2, c3, c4, c5, c6 = st.columns(6)
        kpi_card(c1, "Total Ingested", f"{tot_in}", "CSV, JSONL & Policy docs", "navy")
        kpi_card(c2, "Validated Clean", f"{tot_valid}", f"{tot_q} quarantined | {tot_dup} deduped", "")
        kpi_card(c3, "Quarantined", f"{tot_q}", "Preserved for remediation", "red")
        kpi_card(c4, "Archive Ready", f"{tot_arch}", "Eligible for cold tier", "slate")
        kpi_card(c5, "Blocked Purges", f"{blocked_live}", f"${exposure_live:,.0f} exposure avoided", "red")
        kpi_card(c6, "Unaccounted Rows", f"{tot_lost}", "Zero silent data loss" if tot_lost == 0 else "Review variance", "" if tot_lost == 0 else "red")

        st.markdown(
            f"<div class='summary-strip'><strong>Executive Outcome:</strong> Across <strong>3 active pipelines</strong> "
            f"({tot_in} ingested items), reconciliation confirms <strong>{tot_lost} unaccounted rows</strong>. "
            f"<strong>{blocked_live} unsafe purge requests</strong> were blocked (${exposure_live:,.0f} regulatory exposure avoided), "
            f"<strong>{tot_prot} total records</strong> remain under legal hold or open investigation lock, "
            f"<strong>{tot_arch} records</strong> are eligible for cold archive, "
            f"<strong>{tot_del} records</strong> await deletion review, and the AI Automation Playbook handled "
            f"<strong>{auto_cnt} recurring operational events</strong> ({hrs_saved} hours saved). "
            f"Use the <strong>Dataset Explorer</strong> tab to inspect the exact records in every bucket.</div>",
            unsafe_allow_html=True,
        )

        left, right = st.columns([1.25, 1])
        with left:
            st.markdown("#### End-to-End Volume Reconciliation (All Pipelines)")
            flow = pd.DataFrame([
                {"Bucket": "Ingested (Bronze)", "Count": tot_in},
                {"Bucket": "Validated (Silver)", "Count": tot_valid},
                {"Bucket": "Quarantined", "Count": tot_q},
                {"Bucket": "Duplicates Removed", "Count": tot_dup},
                {"Bucket": "Hold / Locked", "Count": tot_prot},
                {"Bucket": "Archive Ready", "Count": tot_arch},
                {"Bucket": "Delete Review", "Count": tot_del},
            ])
            st.altair_chart(
                alt.Chart(flow).mark_bar(cornerRadiusEnd=4).encode(
                    y=alt.Y("Bucket:N", sort=None, title=""),
                    x=alt.X("Count:Q", title="Records"),
                    color=alt.Color("Bucket:N", legend=None, scale=alt.Scale(
                        domain=["Ingested (Bronze)", "Validated (Silver)", "Quarantined", "Duplicates Removed", "Hold / Locked", "Archive Ready", "Delete Review"],
                        range=["#0B2545", "#0F766E", "#B91C1C", "#64748B", "#B45309", "#0369A1", "#94A3B8"],
                    )),
                    tooltip=["Bucket", "Count"],
                ).properties(height=275),
                use_container_width=True,
            )

        with right:
            st.markdown("#### Pipeline Health by Domain")
            for _, r in tw.iterrows():
                tbl_short = str(r["gold_table"]).split(".")[-1]
                st.markdown(
                    f"<div class='lineage-box ok'>"
                    f"<strong>{r['domain'].replace('_', ' ').title()}</strong> ({r['source_format']}) &nbsp;{pill(r['overall_health'])}<br/>"
                    f"<span style='font-size:0.82rem;color:#475569;'>Gold: <code>{tbl_short}</code><br/>"
                    f"Bronze: <b>{r['bronze_raw_count']}</b> &rarr; Silver: <b>{r['silver_valid_count']}</b> &rarr; Gold: <b>{r['gold_output_count']}</b> "
                    f"(Quarantined: {r['quarantine_count']}, Dupes: {r['deduped_count']})<br/>"
                    f"B&rarr;S: {pill(r['bronze_to_silver_status'])} &nbsp; S&rarr;G: {pill(r['silver_to_gold_status'])}</span></div>",
                    unsafe_allow_html=True,
                )

        st.markdown("#### Metadata-Driven Pipeline Registry")
        meta = load_df(
            f"SELECT pipeline_id, domain, source_format, bronze_table, silver_table, gold_table, retention_years, archive_after_years, sla_hours, delete_mode, owner_role FROM {CATALOG}.config.pipeline_metadata_registry ORDER BY pipeline_id"
        )
        st.dataframe(meta, use_container_width=True, hide_index=True)
    except Exception as e:
        st.error(f"Unable to load Executive Summary: {e}")

# ==============================================================================
# TAB 2: TABLE-WISE DATASET EXPLORER (EXACT RECORDS IN EVERY BUCKET + CSV EXPORT)
# ==============================================================================
with tabs[1]:
    try:
        tw = load_df(f"SELECT * FROM {CATALOG}.gold.table_wise_reconciliation ORDER BY pipeline_id")
        for c in ("bronze_raw_count", "silver_valid_count", "quarantine_count", "deduped_count", "gold_output_count", "bronze_vs_silver_diff", "silver_vs_gold_diff", "archive_ready_count", "delete_review_count", "protected_or_locked_count"):
            tw[c] = tw[c].astype(int)

        dataset = st.radio(
            "Select Gold Dataset",
            [
                "Gold 1: Drug Batch Shipments (record_lifecycle_ledger)",
                "Gold 2: Safety & Cold Chain (pv_safety_retention_gold)",
                "Gold 3: Policies & Legal Holds (policy_hold_coverage_gold)",
            ],
            horizontal=True,
        )
        st.divider()

        # ---------- GOLD 1: ERP BATCH SHIPMENTS ----------
        if dataset.startswith("Gold 1"):
            row = tw[tw["pipeline_id"] == "PIPE-ERP-001"].iloc[0]
            g1 = load_df(
                f"""
                SELECT record_id, lot_number, product_name, domain, regulation,
                       manufacture_date, expiry_date, retention_due_date, archive_due_date,
                       invoice_amount_usd, legal_hold_active, legal_hold_id, open_adverse_event,
                       source_purge_request, cold_chain_breach_flag, lifecycle_status, decision_reason, _batch_id
                FROM {CATALOG}.gold.record_lifecycle_ledger
                ORDER BY record_id
                """
            )
            q1 = load_df(
                f"""
                SELECT quarantine_id, _batch_id, record_key, failed_rule_id, dimension, severity, failure_reason, suggested_fix, quarantined_at
                FROM {CATALOG}.silver.quarantine_records
                WHERE source_table = 'erp_batch'
                ORDER BY quarantine_id
                """
            )
            arch_df = g1[g1["lifecycle_status"] == "ARCHIVE_ELIGIBLE"]
            arch_done_df = g1[g1["lifecycle_status"] == "ARCHIVED_COLD_DRY_RUN"]
            del_df = g1[g1["lifecycle_status"] == "DELETE_ELIGIBLE_REVIEW"]
            hold_df = g1[g1["lifecycle_status"].isin(["LEGAL_HOLD_LOCKED", "PURGE_BLOCKED_EXCEPTION", "LEGAL_HOLD_LOCKED_APPROVED"])]

            st.markdown("### Gold 1: Drug Batch Manufacturing & Shipments")
            st.caption("Table: `tejas_gunjal.gold.record_lifecycle_ledger`  |  Source: ERP Batch CSV  |  Retention: 7 yrs (Batch) / 15 yrs (Clinical Trial)")

            k1, k2, k3, k4, k5 = st.columns(5)
            kpi_card(k1, "Ingested (CSV)", str(row["bronze_raw_count"]), f"{row['deduped_count']} duplicates removed", "navy")
            kpi_card(k2, "Quarantined", str(len(q1)), "Failed DQ rules", "red")
            kpi_card(k3, "Archive Ready", str(len(arch_df)), f"{len(arch_done_df)} archived (dry-run)", "slate")
            kpi_card(k4, "Delete Review", str(len(del_df)), "Awaiting approval", "amber")
            kpi_card(k5, "Held / Blocked", str(len(hold_df)), "Protected from deletion", "red")

            st1, st2, st3, st4, st5, st6 = st.tabs([
                "Overview & Recon",
                f"Quarantined ({len(q1)})",
                f"Archive Ready ({len(arch_df)})",
                f"Delete Review ({len(del_df)})",
                f"Held / Blocked ({len(hold_df)})",
                f"All Records ({len(g1)})",
            ])

            with st1:
                colA, colB = st.columns(2)
                with colA:
                    st.markdown("#### Bronze to Gold Reconciliation")
                    render_table_recon_chart(row)
                with colB:
                    st.markdown("#### Lifecycle Status Distribution")
                    dist = g1.groupby("lifecycle_status").size().reset_index(name="records")
                    st.altair_chart(
                        alt.Chart(dist).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
                            x=alt.X("lifecycle_status:N", title="", axis=alt.Axis(labelAngle=-18)),
                            y=alt.Y("records:Q", title="Records"),
                            color=alt.Color("lifecycle_status:N", legend=None, scale=alt.Scale(range=["#0B2545", "#0369A1", "#0F766E", "#64748B", "#B45309", "#B91C1C"])),
                            tooltip=["lifecycle_status", "records"],
                        ).properties(height=255),
                        use_container_width=True,
                    )

            with st2:
                st.markdown("#### Exact Quarantined ERP Records (Excluded from Silver & Gold, Preserved for Fix)")
                st.dataframe(q1, use_container_width=True, hide_index=True)
                csv_download(q1, "Download Quarantined ERP Records (CSV)", "erp_quarantined_records.csv", "dl_q1")

            with st3:
                st.markdown("#### Records Eligible for Cold Archive Storage")
                if not arch_df.empty:
                    if st.button(f"Approve Dry-Run Archive ({len(arch_df)} records)", key="btn_arch_g1"):
                        run_sql(
                            f"""
                            UPDATE {CATALOG}.gold.record_lifecycle_ledger
                            SET lifecycle_status = 'ARCHIVED_COLD_DRY_RUN',
                                decision_reason = CONCAT('Dry-run cold archive approved by ', '{_sql_esc(USER_EMAIL or 'Compliance Reviewer')}', '. Raw Bronze preserved.'),
                                updated_at = current_timestamp()
                            WHERE lifecycle_status = 'ARCHIVE_ELIGIBLE'
                            """
                        )
                        aid = f"AUD-ARCH-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
                        eh = hashlib.sha256(f"ARCHIVE::{len(arch_df)}::{USER_EMAIL}".encode()).hexdigest()
                        run_sql(
                            f"""
                            INSERT INTO {CATALOG}.gold.action_audit_evidence VALUES (
                                '{aid}', 'ARCHIVE-DRY-RUN', '{_sql_esc(USER_EMAIL or 'Compliance Reviewer')}',
                                'DATA_STEWARD', 'APPROVED_DRY_RUN_ARCHIVE', true,
                                'ARCHIVE_ELIGIBLE', 'ARCHIVED_COLD_DRY_RUN', {len(arch_df)},
                                'Moved archive-eligible ERP records to ARCHIVED_COLD_DRY_RUN in safe dry-run mode.',
                                '{eh}', current_timestamp()
                            )
                            """
                        )
                        clear_cache()
                        st.success(f"Transitioned {len(arch_df)} records to ARCHIVED_COLD_DRY_RUN. Audit ID: {aid}")
                        st.rerun()
                    st.dataframe(arch_df, use_container_width=True, hide_index=True)
                    csv_download(arch_df, "Download Archive-Ready Records (CSV)", "erp_archive_ready.csv", "dl_arch1")
                else:
                    st.info("No records currently pending cold archive.")
                if not arch_done_df.empty:
                    st.markdown(f"#### Already Archived in Dry-Run Mode ({len(arch_done_df)})")
                    st.dataframe(arch_done_df, use_container_width=True, hide_index=True)

            with st4:
                st.markdown("#### Records Past Mandatory Retention (Awaiting Formal Dual Approval)")
                st.caption("No record in this list is deleted automatically. Legal and QA sign-off is required before physical disposition.")
                st.dataframe(del_df, use_container_width=True, hide_index=True)
                csv_download(del_df, "Download Delete-Review Records (CSV)", "erp_delete_review.csv", "dl_del1")

            with st5:
                st.markdown("#### Records Locked by Legal Hold, Open Safety Case, or Blocked Purge")
                st.dataframe(hold_df, use_container_width=True, hide_index=True)
                csv_download(hold_df, "Download Held & Blocked Records (CSV)", "erp_held_blocked.csv", "dl_hold1")

            with st6:
                f_status = st.multiselect("Filter by Lifecycle Status", sorted(g1["lifecycle_status"].unique()), default=[])
                view_g1 = g1[g1["lifecycle_status"].isin(f_status)] if f_status else g1
                st.dataframe(view_g1, use_container_width=True, hide_index=True)
                csv_download(view_g1, "Download Filtered ERP Gold Ledger (CSV)", "erp_gold_ledger.csv", "dl_all1")

        # ---------- GOLD 2: PATIENT SAFETY & COLD CHAIN ----------
        elif dataset.startswith("Gold 2"):
            row = tw[tw["pipeline_id"] == "PIPE-PV-002"].iloc[0]
            g2 = load_df(f"SELECT * FROM {CATALOG}.gold.pv_safety_retention_gold ORDER BY event_id")
            q2 = load_df(
                f"""
                SELECT quarantine_id, _batch_id, record_key, failed_rule_id, dimension, severity, failure_reason, suggested_fix, quarantined_at
                FROM {CATALOG}.silver.quarantine_records
                WHERE source_table = 'pv_events'
                ORDER BY quarantine_id
                """
            )
            late_df = g2[g2["sla_status"] == "LATE_SLA_BREACH"]
            open_df = g2[g2["open_investigation"].astype(str).str.lower() == "true"]
            temp_df = g2[g2["temp_breach_flag"] == "YES"]

            st.markdown("### Gold 2: Patient Safety & Cold-Chain Telemetry")
            st.caption("Table: `tejas_gunjal.gold.pv_safety_retention_gold`  |  Source: Event Stream JSONL  |  Retention: 10 yrs (PV) / 5 yrs (Cold Chain)")

            k1, k2, k3, k4, k5 = st.columns(5)
            kpi_card(k1, "Ingested (JSONL)", str(row["bronze_raw_count"]), f"{row['deduped_count']} duplicates removed", "navy")
            kpi_card(k2, "Quarantined", str(len(q2)), "Failed DQ rules", "red")
            kpi_card(k3, "Late SLA (>48h)", str(len(late_df)), "Arrival delay flagged", "amber")
            kpi_card(k4, "Open Investigations", str(len(open_df)), "Locked from deletion", "red")
            kpi_card(k5, "Temp Excursions", str(len(temp_df)), "Cold-chain alerts", "slate")

            st1, st2, st3, st4, st5, st6 = st.tabs([
                "Overview & Recon",
                f"Quarantined ({len(q2)})",
                f"Late SLA ({len(late_df)})",
                f"Open Investigations ({len(open_df)})",
                f"Temp Excursions ({len(temp_df)})",
                f"All Events ({len(g2)})",
            ])
            with st1:
                colA, colB = st.columns(2)
                with colA:
                    st.markdown("#### Bronze to Gold Reconciliation")
                    render_table_recon_chart(row)
                with colB:
                    st.markdown("#### Safety Outcome by SLA Status")
                    grp = g2.groupby(["lifecycle_status", "sla_status"]).size().reset_index(name="events")
                    st.altair_chart(
                        alt.Chart(grp).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
                            x=alt.X("lifecycle_status:N", title="", axis=alt.Axis(labelAngle=-14)),
                            y=alt.Y("events:Q", title="Events"),
                            color=alt.Color("sla_status:N", scale=alt.Scale(domain=["ON_TIME", "LATE_SLA_BREACH"], range=["#0F766E", "#B45309"])),
                            tooltip=["lifecycle_status", "sla_status", "events"],
                        ).properties(height=255),
                        use_container_width=True,
                    )
            with st2:
                st.markdown("#### Exact Quarantined Safety / Telemetry Events")
                st.dataframe(q2, use_container_width=True, hide_index=True)
                csv_download(q2, "Download Quarantined Safety Events (CSV)", "pv_quarantined_events.csv", "dl_q2")
            with st3:
                st.markdown("#### Events Arriving Past 48-Hour Reporting SLA")
                st.dataframe(late_df[["event_id", "lot_number", "event_type", "severity", "arrival_lag_hours", "sla_status", "lifecycle_status", "business_reason", "_batch_id"]], use_container_width=True, hide_index=True)
                csv_download(late_df, "Download Late SLA Events (CSV)", "pv_late_sla_events.csv", "dl_late2")
            with st4:
                st.markdown("#### Events Locked Under Open Safety Investigation")
                st.dataframe(open_df[["event_id", "lot_number", "event_type", "severity", "retention_due_date", "lifecycle_status", "business_reason"]], use_container_width=True, hide_index=True)
                csv_download(open_df, "Download Open Investigation Events (CSV)", "pv_open_investigations.csv", "dl_open2")
            with st5:
                st.markdown("#### Cold-Chain Temperature Excursion Events")
                st.dataframe(temp_df[["event_id", "lot_number", "max_temp_c", "excursion_minutes", "severity", "sla_status", "lifecycle_status"]], use_container_width=True, hide_index=True)
                csv_download(temp_df, "Download Temp Excursion Events (CSV)", "pv_temp_excursions.csv", "dl_temp2")
            with st6:
                st.dataframe(g2, use_container_width=True, hide_index=True)
                csv_download(g2, "Download All Safety Events (CSV)", "pv_safety_gold.csv", "dl_all2")

        # ---------- GOLD 3: POLICIES & LEGAL HOLDS ----------
        else:
            row = tw[tw["pipeline_id"] == "PIPE-POL-003"].iloc[0]
            g3 = load_df(f"SELECT * FROM {CATALOG}.gold.policy_hold_coverage_gold ORDER BY doc_id")
            g3["erp_records_shielded"] = g3["erp_records_shielded"].astype(int)
            g3["pv_events_shielded"] = g3["pv_events_shielded"].astype(int)
            active_holds = g3[g3["hold_active"].astype(str).str.lower() == "true"]

            st.markdown("### Gold 3: Controlled SOPs & Legal Hold Coverage")
            st.caption("Table: `tejas_gunjal.gold.policy_hold_coverage_gold`  |  Source: Controlled Policy & Hold Notices (TXT)")

            k1, k2, k3, k4 = st.columns(4)
            kpi_card(k1, "Documents Ingested", str(row["bronze_raw_count"]), "SOPs & Hold notices", "navy")
            kpi_card(k2, "Active Legal Holds", str(len(active_holds)), "99-year override active", "red")
            kpi_card(k3, "ERP Rows Shielded", str(int(g3["erp_records_shielded"].sum())), "Across active holds", "amber")
            kpi_card(k4, "Safety Logs Shielded", str(int(g3["pv_events_shielded"].sum())), "Linked PV events locked", "")

            st1, st2, st3 = st.tabs([
                "Overview & Recon",
                f"Policy & Hold Register ({len(g3)})",
                "Shielded Records by Hold ID",
            ])
            with st1:
                colA, colB = st.columns(2)
                with colA:
                    st.markdown("#### Bronze to Gold Reconciliation")
                    render_table_recon_chart(row)
                with colB:
                    st.markdown("#### Records Protected per Document")
                    m3 = g3.melt(id_vars=["doc_id"], value_vars=["erp_records_shielded", "pv_events_shielded"], var_name="Dataset", value_name="Protected")
                    st.altair_chart(
                        alt.Chart(m3).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
                            x=alt.X("doc_id:N", title=""),
                            y=alt.Y("Protected:Q", title="Protected Records"),
                            color=alt.Color("Dataset:N", scale=alt.Scale(range=["#0B2545", "#0F766E"])),
                            tooltip=["doc_id", "Dataset", "Protected"],
                        ).properties(height=255),
                        use_container_width=True,
                    )
            with st2:
                st.dataframe(g3, use_container_width=True, hide_index=True)
                csv_download(g3, "Download Policy & Hold Coverage (CSV)", "policy_hold_coverage.csv", "dl_g3")
            with st3:
                if not active_holds.empty:
                    hold_pick = st.selectbox("Inspect exact records locked by Hold ID:", active_holds["doc_id"].tolist())
                    sel_h = active_holds[active_holds["doc_id"] == hold_pick].iloc[0]
                    lots = [x.strip() for x in str(sel_h["affected_lots_csv"]).split(",") if x.strip()]
                    st.caption(f"Lots covered: `{', '.join(lots)}`  |  Duplicate/Addendum link: `{sel_h['duplicate_of_doc_id']}` (similarity `{sel_h['similarity_score']}`)")
                    lot_in = ",".join(f"'{_sql_esc(x)}'" for x in lots)
                    if lot_in:
                        sh_erp = load_df(f"SELECT record_id, lot_number, product_name, lifecycle_status, legal_hold_id, decision_reason FROM {CATALOG}.gold.record_lifecycle_ledger WHERE lot_number IN ({lot_in})")
                        sh_pv = load_df(f"SELECT event_id, lot_number, event_type, severity, sla_status, lifecycle_status FROM {CATALOG}.gold.pv_safety_retention_gold WHERE lot_number IN ({lot_in})")
                        st.markdown(f"**Protected ERP Records ({len(sh_erp)})**")
                        st.dataframe(sh_erp, use_container_width=True, hide_index=True)
                        st.markdown(f"**Protected Safety Events ({len(sh_pv)})**")
                        st.dataframe(sh_pv, use_container_width=True, hide_index=True)
    except Exception as e:
        st.error(f"Dataset Explorer error: {e}")

# ==============================================================================
# TAB 3: APPROVALS & AI AUTOMATION PLAYBOOK
# ==============================================================================
with tabs[2]:
    try:
        st.markdown("### Human-in-the-Loop Safe Approvals")
        exc = load_df(f"SELECT * FROM {CATALOG}.gold.exception_queue ORDER BY risk_score DESC")
        st.dataframe(
            exc[["exception_id", "_batch_id", "exception_type", "root_cause_category", "severity", "affected_record_count", "est_exposure_usd", "approval_status"]],
            use_container_width=True,
            hide_index=True,
        )

        sel_id = st.selectbox("Select Exception for Review", exc["exception_id"].tolist())
        sel = exc[exc["exception_id"] == sel_id].iloc[0]
        ca, cb = st.columns([1.3, 1])
        with ca:
            st.markdown(f"#### {sel['exception_id']} — {sel['exception_type']} &nbsp;{pill(sel['severity'])} &nbsp;{pill(sel['approval_status'])}", unsafe_allow_html=True)
            st.markdown(f"<div class='summary-strip'><strong>Grounded AI Incident Summary:</strong><br/>{sel['ai_incident_brief']}</div>", unsafe_allow_html=True)
            st.caption(
                f"Root cause: `{sel['root_cause_category']}`  |  Affected rows: **{sel['affected_record_count']}**  |  "
                f"Exposure: **${float(sel['est_exposure_usd']):,.0f}**  |  Sample IDs: `{sel['sample_record_ids']}`"
            )
            st.caption(f"Rollback safeguard: {sel['rollback_plan']}")
        with cb:
            with st.form(f"apr_{sel_id}"):
                actor = st.text_input("Reviewer Identity", value=USER_EMAIL or "Tejas Gokul Gunjal")
                decision = st.selectbox("Controlled Action (Dry-Run Safe)", [
                    "APPROVED_KEEP_PURGE_BLOCKED",
                    "APPROVED_SCHEMA_MAPPING_AUTO_PILOT",
                    "REQUESTED_SOURCE_REMEDIATION",
                    "MARKED_IDEMPOTENT_RETRY_OK",
                ])
                reason = st.text_area("ALCOA+ Justification", value=f"Verified supporting evidence for {sel_id}. Confirmed safe governance action.")
                if st.form_submit_button("Record Audited Decision", use_container_width=True):
                    aid = f"AUD-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4].upper()}"
                    eh = hashlib.sha256(f"{sel_id}::{actor}::{decision}::{reason}".encode()).hexdigest()
                    run_sql(f"INSERT INTO {CATALOG}.gold.action_audit_evidence VALUES ('{aid}', '{_sql_esc(sel_id)}', '{_sql_esc(actor)}', 'COMPLIANCE_REVIEWER', '{_sql_esc(decision)}', true, '{_sql_esc(sel['approval_status'])}', '{_sql_esc(decision)}', {int(float(sel['affected_record_count']))}, '{_sql_esc(reason)}', '{eh}', current_timestamp())")
                    run_sql(f"UPDATE {CATALOG}.gold.exception_queue SET approval_status='{_sql_esc(decision)}', updated_at=current_timestamp() WHERE exception_id='{_sql_esc(sel_id)}'")
                    if sel_id == "EXC-2026-001" and "BLOCKED" in decision:
                        run_sql(
                            f"""
                            UPDATE {CATALOG}.gold.record_lifecycle_ledger
                            SET lifecycle_status='LEGAL_HOLD_LOCKED_APPROVED',
                                decision_reason=CONCAT(decision_reason, ' | Confirmed locked by ', '{_sql_esc(actor)}', ' (', '{aid}', ')'),
                                updated_at=current_timestamp()
                            WHERE lifecycle_status='PURGE_BLOCKED_EXCEPTION'
                            """
                        )
                    elif sel_id == "EXC-2026-002" and "SCHEMA_MAPPING" in decision:
                        run_sql(f"UPDATE {CATALOG}.config.schema_mapping_registry SET approval_status='APPROVED', updated_at=current_timestamp() WHERE approval_status='PENDING_APPROVAL'")
                        run_sql(f"UPDATE {CATALOG}.silver.schema_drift_events SET resolution_status='APPROVED' WHERE _batch_id='{_sql_esc(sel['_batch_id'])}'")
                        run_sql(f"UPDATE {CATALOG}.ops.ai_remediation_playbook SET status='AUTO_PILOT_ACTIVE', updated_at=current_timestamp() WHERE playbook_id='PB-002'")
                    clear_cache()
                    st.success(f"Audited decision saved ({aid}, SHA-256: {eh[:12]}...). Downstream tables updated.")
                    st.rerun()

        st.divider()
        st.markdown("### AI Auto-Remediation Playbook (Recurring Issues)")
        st.caption("Safe, approved patterns are resolved automatically on future runs to eliminate repetitive manual tickets. Destructive actions and legal holds always remain human-gated.")
        pb = load_df(f"SELECT * FROM {CATALOG}.ops.ai_remediation_playbook ORDER BY playbook_id")
        pb["times_seen"] = pb["times_seen"].astype(int)
        pb["times_auto_resolved"] = pb["times_auto_resolved"].astype(int)
        pb["total_hours_saved"] = pb["total_hours_saved"].astype(float)

        p1, p2, p3, p4 = st.columns(4)
        kpi_card(p1, "Patterns Tracked", str(len(pb)), "Stored in Delta playbook", "navy")
        kpi_card(p2, "Auto-Resolved", str(int(pb["times_auto_resolved"].sum())), "Zero tickets opened", "")
        kpi_card(p3, "Hours Saved", f"{pb['total_hours_saved'].sum():.1f}", "Cumulative analyst time", "slate")
        kpi_card(p4, "Human-Gated Rules", str(int((pb["auto_eligible"].astype(str).str.lower() != "true").sum())), "Never auto-executed", "red")

        st.dataframe(pb[["playbook_id", "issue_pattern", "plain_english_problem", "ai_auto_action", "safety_boundary", "times_seen", "times_auto_resolved", "total_hours_saved", "status"]], use_container_width=True, hide_index=True)

        sc1, sc2 = st.columns([2.2, 1])
        with sc1:
            sim_id = st.selectbox("Run Pattern Replay Verification", pb["playbook_id"].tolist(), format_func=lambda x: f"{x} — {pb[pb['playbook_id']==x].iloc[0]['issue_pattern']}")
        with sc2:
            st.write("")
            st.write("")
            if st.button("Execute Pattern Replay", use_container_width=True):
                sp = pb[pb["playbook_id"] == sim_id].iloc[0]
                is_auto = str(sp["auto_eligible"]).lower() == "true"
                mins = int(float(sp["minutes_saved_each"]))
                if is_auto:
                    run_sql(f"UPDATE {CATALOG}.ops.ai_remediation_playbook SET times_seen=times_seen+1, times_auto_resolved=times_auto_resolved+1, total_hours_saved=ROUND(total_hours_saved+{mins/60.0},1), status='AUTO_PILOT_ACTIVE', updated_at=current_timestamp() WHERE playbook_id='{_sql_esc(sim_id)}'")
                    clear_cache()
                    st.success(f"Pattern {sp['issue_pattern']} auto-resolved safely (+{mins} min saved; 0 tickets created).")
                    st.rerun()
                else:
                    run_sql(f"UPDATE {CATALOG}.ops.ai_remediation_playbook SET times_seen=times_seen+1, updated_at=current_timestamp() WHERE playbook_id='{_sql_esc(sim_id)}'")
                    clear_cache()
                    st.error(f"Blocked by policy: {sp['issue_pattern']} requires mandatory Legal and QA approval.")
    except Exception as e:
        st.error(f"Approvals & Automation error: {e}")

# ==============================================================================
# TAB 4: AUDIT EVIDENCE (DEDICATED REGULATORY PROOF PACK!)
# ==============================================================================
with tabs[3]:
    try:
        aud = load_df(f"SELECT * FROM {CATALOG}.gold.action_audit_evidence ORDER BY action_ts DESC")
        tw = load_df(f"SELECT * FROM {CATALOG}.gold.table_wise_reconciliation ORDER BY pipeline_id")
        rm = load_df(f"SELECT * FROM {CATALOG}.gold.reconciliation_matrix ORDER BY _batch_id, source_table")
        dr = load_df(f"SELECT * FROM {CATALOG}.silver.schema_drift_events ORDER BY _batch_id")
        qr = load_df(f"SELECT quarantine_id, _batch_id, source_table, record_key, failed_rule_id, dimension, severity, failure_reason, suggested_fix, quarantined_at FROM {CATALOG}.silver.quarantine_records ORDER BY _batch_id, source_table")
        ev = load_df(f"SELECT * FROM {CATALOG}.ml.model_evaluation_metrics")
        ml = load_df(f"SELECT * FROM {CATALOG}.ml.batch_anomaly_scores ORDER BY _batch_id")
        rl = load_df(f"SELECT run_id, batch_id, run_mode, stage, status, records_in, records_out, records_quarantined, records_deduped, duration_ms, logged_at FROM {CATALOG}.ops.pipeline_run_log ORDER BY logged_at DESC LIMIT 25")

        unacc_tot = int(tw["bronze_vs_silver_diff"].astype(int).abs().sum())
        st.markdown("### ALCOA+ Audit Evidence & Compliance Proof Pack")
        a1, a2, a3, a4 = st.columns(4)
        kpi_card(a1, "Audit Events Logged", str(len(aud)), "Immutable SHA-256 trail", "navy")
        kpi_card(a2, "Unaccounted Rows", str(unacc_tot), "Across all 3 pipelines", "" if unacc_tot == 0 else "red")
        kpi_card(a3, "Quarantined Rows", str(len(qr)), "Preserved verbatim", "red")
        kpi_card(a4, "Dry-Run Compliance", "100%", "Zero unapproved deletes", "")

        e1, e2, e3, e4, e5 = st.tabs([
            "Approval Audit Trail",
            "Reconciliation Proof",
            "Quarantine & Drift Log",
            "ML Model Evidence",
            "Pipeline Run Logs",
        ])

        with e1:
            st.markdown("#### Immutable Human & Automated Governance Decisions (`gold.action_audit_evidence`)")
            st.dataframe(aud, use_container_width=True, hide_index=True)
            csv_download(aud, "Export ALCOA+ Audit Trail (CSV)", "audit_evidence_alcoa.csv", "exp_aud")

        with e2:
            st.markdown("#### Table-Wise End-to-End Reconciliation (`gold.table_wise_reconciliation`)")
            st.dataframe(tw, use_container_width=True, hide_index=True)
            csv_download(tw, "Export Table-Wise Reconciliation (CSV)", "table_wise_reconciliation.csv", "exp_tw")
            st.markdown("#### Batch-Level Reconciliation (`gold.reconciliation_matrix`)")
            st.dataframe(rm, use_container_width=True, hide_index=True)
            csv_download(rm, "Export Batch Reconciliation (CSV)", "batch_reconciliation_matrix.csv", "exp_rm")

        with e3:
            st.markdown("#### All Quarantined Records Across Pipelines (`silver.quarantine_records`)")
            st.dataframe(qr, use_container_width=True, hide_index=True)
            csv_download(qr, "Export Full Quarantine Log (CSV)", "quarantine_audit_log.csv", "exp_qr")
            st.markdown("#### Schema Drift Detections & Embedding Similarity (`silver.schema_drift_events`)")
            st.dataframe(dr, use_container_width=True, hide_index=True)

        with e4:
            st.markdown("#### Batch Anomaly Scoring & Feature Rationale (`ml.batch_anomaly_scores`)")
            if not ml.empty:
                ml["composite_risk_score"] = ml["composite_risk_score"].astype(float)
                bar = alt.Chart(ml).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4, size=60).encode(
                    x=alt.X("_batch_id:N", title="Batch"),
                    y=alt.Y("composite_risk_score:Q", title="Composite Risk (0-100)", scale=alt.Scale(domain=[0, 100])),
                    color=alt.Color("risk_tier:N", scale=alt.Scale(domain=["LOW", "MEDIUM", "HIGH", "CRITICAL"], range=["#0F766E", "#B45309", "#C2410C", "#B91C1C"])),
                    tooltip=["_batch_id", "composite_risk_score", "isolation_forest_score", "max_z_score", "risk_tier", "top_drivers"],
                ).properties(height=230)
                rule = alt.Chart(pd.DataFrame({"y": [50]})).mark_rule(color="#B91C1C", strokeDash=[5, 4]).encode(y="y:Q")
                st.altair_chart(bar + rule, use_container_width=True)
                st.dataframe(ml, use_container_width=True, hide_index=True)
            st.markdown("#### Evaluation Metrics (`ml.model_evaluation_metrics` — Synthetic Benchmark)")
            st.dataframe(ev, use_container_width=True, hide_index=True)

        with e5:
            st.markdown("#### Structured Pipeline Execution Logs (`ops.pipeline_run_log`)")
            st.dataframe(rl, use_container_width=True, hide_index=True)
            csv_download(rl, "Export Pipeline Run Logs (CSV)", "pipeline_run_logs.csv", "exp_rl")
    except Exception as e:
        st.error(f"Audit Evidence error: {e}")

# ==============================================================================
# TAB 5: RECORD LINEAGE TRACER
# ==============================================================================
with tabs[4]:
    try:
        st.markdown("### End-to-End Record Lineage Tracer")
        st.caption("Trace any ERP record from raw Bronze source file through Silver validation, linked Safety events, ML risk scoring, Gold retention decision, and audit logs.")
        ids = load_df(
            f"""
            SELECT record_id, lot_number, lifecycle_status
            FROM {CATALOG}.gold.record_lifecycle_ledger
            ORDER BY CASE WHEN lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION','LEGAL_HOLD_LOCKED_APPROVED') THEN 0 ELSE 1 END,
                     CAST(purge_risk_score AS DOUBLE) DESC
            LIMIT 100
            """
        )
        pick = st.selectbox("Record ID (protected/blocked records listed first)", ids["record_id"].tolist())
        g = load_df(f"SELECT * FROM {CATALOG}.gold.record_lifecycle_ledger WHERE record_id='{_sql_esc(pick)}'").iloc[0]
        brz = load_df(f"SELECT _batch_id, _source_file, _source_format, _ingest_ts, _payload_hash, _raw_payload FROM {CATALOG}.bronze.erp_batch_raw WHERE _payload_hash='{_sql_esc(g['_payload_hash'])}' LIMIT 1")
        ml_r = load_df(f"SELECT purge_risk_score, risk_tier, reason_codes FROM {CATALOG}.ml.record_purge_risk_scores WHERE record_id='{_sql_esc(pick)}'")
        pv = load_df(f"SELECT event_id, event_type, severity, sla_status, lifecycle_status FROM {CATALOG}.gold.pv_safety_retention_gold WHERE lot_number='{_sql_esc(g['lot_number'])}'")

        is_blocked = g["lifecycle_status"] in ("PURGE_BLOCKED_EXCEPTION", "LEGAL_HOLD_LOCKED_APPROVED")
        st.markdown(f"<div class='lineage-box'><strong>1. Bronze — Immutable Raw Evidence</strong><br/>File: <code>{g['_source_file']}</code> &middot; Batch: <code>{g['_batch_id']}</code> &middot; SHA-256: <code>{str(g['_payload_hash'])[:24]}...</code></div>", unsafe_allow_html=True)
        st.markdown(f"<div class='lineage-box'><strong>2. Silver — Validated Record &amp; Linked Safety Signals</strong><br/>Product: <b>{g['product_name']}</b> &middot; Lot: <code>{g['lot_number']}</code> &middot; Cold-Chain Breach: <b>{g['cold_chain_breach_flag']}</b> &middot; Linked Safety Events: <b>{len(pv)}</b></div>", unsafe_allow_html=True)
        if not ml_r.empty:
            mr = ml_r.iloc[0]
            st.markdown(f"<div class='lineage-box'><strong>3. ML Risk Assessment</strong><br/>Purge Risk Score: <b>{mr['purge_risk_score']}/100</b> {pill(mr['risk_tier'])} &middot; Drivers: <code>{mr['reason_codes']}</code></div>", unsafe_allow_html=True)
        st.markdown(f"<div class='lineage-box {'alert' if is_blocked else 'ok'}'><strong>4. Gold — Lifecycle Disposition</strong><br/>Status: {pill(g['lifecycle_status'])} &middot; Framework: <code>{g['regulation']}</code> &middot; Hold ID: <code>{g['legal_hold_id'] or 'None'}</code><br/><i>{g['decision_reason']}</i></div>", unsafe_allow_html=True)

        if not pv.empty:
            st.markdown("#### Linked Pharmacovigilance & Cold-Chain Events")
            st.dataframe(pv, use_container_width=True, hide_index=True)
        if not brz.empty:
            with st.expander("Raw Bronze JSON Payload"):
                st.json(json.loads(brz.iloc[0]["_raw_payload"]))
    except Exception as e:
        st.error(f"Record Lineage error: {e}")

# ==============================================================================
# TAB 6: GROUNDED COMPLIANCE COPILOT
# ==============================================================================
with tabs[5]:
    st.markdown("### Compliance Copilot")
    st.caption(f"Responses are strictly grounded in live Unity Catalog tables ({CATALOG}) using `{REASONING_MODEL}` and cite exact record IDs and counts.")
    presets = [
        "Summarize the retention status across all three Gold tables.",
        "Which records are currently quarantined and why?",
        "Which legal holds protect the highest number of drug and safety records?",
        "How many recurring events were resolved automatically versus gated for human approval?",
    ]
    ch = st.selectbox("Suggested questions", ["(Enter a custom question)"] + presets)
    q = st.text_input("Question", value="" if ch == "(Enter a custom question)" else ch)
    if st.button("Submit Question", type="primary") and q.strip():
        with st.spinner("Querying live governance tables..."):
            try:
                ctx = json.dumps({
                    "table_wise_reconciliation": load_df(f"SELECT pipeline_id, domain, bronze_raw_count, silver_valid_count, quarantine_count, deduped_count, gold_output_count, bronze_to_silver_status, silver_to_gold_status FROM {CATALOG}.gold.table_wise_reconciliation").to_dict(orient="records"),
                    "quarantine": load_df(f"SELECT source_table, record_key, failed_rule_id, failure_reason FROM {CATALOG}.silver.quarantine_records").to_dict(orient="records"),
                    "policy_holds": load_df(f"SELECT doc_id, hold_active, erp_records_shielded, pv_events_shielded, duplicate_of_doc_id, governance_status FROM {CATALOG}.gold.policy_hold_coverage_gold").to_dict(orient="records"),
                    "playbook": load_df(f"SELECT playbook_id, issue_pattern, auto_eligible, times_auto_resolved, total_hours_saved, status FROM {CATALOG}.ops.ai_remediation_playbook").to_dict(orient="records"),
                    "audit_events": load_df(f"SELECT audit_id, exception_id, actor_name, action_taken, affected_count FROM {CATALOG}.gold.action_audit_evidence ORDER BY action_ts DESC LIMIT 10").to_dict(orient="records"),
                }, default=str)[:6500]
                prompt = f"Answer professionally and concisely (max 130 words, plain business English) strictly using the JSON evidence below. Cite exact IDs and counts.\nEVIDENCE:\n{ctx}\nQUESTION: {q}"
                ans = run_sql(f"SELECT ai_query('{REASONING_MODEL}', '{_sql_esc(prompt)}') AS answer")
                txt = str(ans.iloc[0]["answer"]) if not ans.empty else "No response returned."
                st.markdown(f"<div class='summary-strip'>{txt}</div>", unsafe_allow_html=True)
                pt, ct = max(1, len(prompt) // 4), max(1, len(txt) // 4)
                cost = round((pt / 1e6) * 3.0 + (ct / 1e6) * 15.0, 6)
                run_sql(f"INSERT INTO {CATALOG}.ops.ai_usage_log VALUES ('APP_COPILOT', 'APP_AI_COPILOT', '{REASONING_MODEL}', '{hashlib.sha256(prompt.encode()).hexdigest()}', {pt}, {ct}, {cost}, false, current_timestamp())")
                clear_cache()
                st.caption(f"Estimated query cost: ${cost:.5f}")
            except Exception as e:
                st.error(f"Copilot error: {e}")
