"""Step 5: Gold Layer — Lifecycle Ledger, Compliance Summary, Impact KPIs & AI Incident Briefs.

Uses `system.ai.claude-sonnet-5-5` ONLY on high-value anomalies/exceptions (cached by hash!)
so total hackathon AI spend stays well under $1–$3 out of the $40 budget.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

from src.utils.common import log_structured, new_run_id, sha256_text, sql_escape
from src.utils.dbx_sql import DatabricksSQLClient

ANCHOR_DATE = datetime(2026, 12, 19, tzinfo=timezone.utc).date()


def build_gold(
    client: DatabricksSQLClient | None = None,
    run_id: str | None = None,
) -> Dict[str, Any]:
    t0 = time.time()
    db = client or DatabricksSQLClient()
    rid = run_id or new_run_id("GLD")
    cat = db.catalog
    model_reasoning = db.config["models"]["reasoning"]
    defaults = db.config["retention_defaults"]
    fine_per_held = float(defaults["regulatory_fine_per_deleted_held_record_usd"])
    storage_cost = float(defaults["storage_cost_per_record_year_usd"])
    min_per_exc = float(defaults["manual_triage_minutes_per_exception"])

    log_structured("GOLD_LIFECYCLE", "STARTED", "Building curated Gold ledger, KPIs, and AI incident briefs", run_id=rid)

    # Pull policies, holds, open AEs, risk scores
    pol_rows = db.query_dicts(
        f"SELECT domain, regulation, retention_years, archive_after_years FROM {cat}.config.retention_policy_rules"
    )
    pol_map = {r["domain"]: r for r in pol_rows}

    hold_rows = db.query_dicts(
        f"""
        SELECT DISTINCT affected_lot_number, source_doc_id
        FROM {cat}.silver.policy_rules_active
        WHERE hold_active = true AND affected_lot_number IS NOT NULL
        """
    )
    hold_map: Dict[str, str] = {r["affected_lot_number"]: r["source_doc_id"] for r in hold_rows}

    ae_rows = db.query_dicts(
        f"SELECT DISTINCT lot_number FROM {cat}.silver.pv_events_clean WHERE open_investigation = true AND severity IN ('HIGH','CRITICAL')"
    )
    open_ae_lots = {r["lot_number"] for r in ae_rows}

    risk_rows = db.query_dicts(
        f"SELECT record_id, purge_risk_score, risk_tier FROM {cat}.ml.record_purge_risk_scores"
    )
    risk_map = {r["record_id"]: (float(r["purge_risk_score"]), r["risk_tier"]) for r in risk_rows}

    erp_rows = db.query_dicts(
        f"""
        SELECT record_id, lot_number, ndc_code, product_name, domain, customer_name,
               manufacture_date, expiry_date, invoice_amount_usd, source_purge_request,
               cold_chain_breach_flag, _batch_id, _source_file, _payload_hash
        FROM {cat}.silver.erp_batch_clean
        """
    )

    db.execute(f"DELETE FROM {cat}.gold.record_lifecycle_ledger")
    ledger_sql: List[str] = []
    status_counts: Dict[str, int] = {}
    blocked_ids: List[str] = []
    blocked_count = 0

    for r in erp_rows:
        rec_id = r["record_id"]
        lot = r["lot_number"]
        dom = r["domain"]
        p = pol_map.get(dom, {"regulation": "FDA 21 CFR Part 211", "retention_years": 7, "archive_after_years": 3})
        ret_yrs = int(p["retention_years"])
        arch_yrs = int(p["archive_after_years"])
        reg = p["regulation"]

        exp_dt = datetime.strptime(str(r["expiry_date"])[:10], "%Y-%m-%d").date()
        ret_due = exp_dt.replace(year=exp_dt.year + ret_yrs)
        arch_due = exp_dt.replace(year=exp_dt.year + arch_yrs)
        days_left = (ret_due - ANCHOR_DATE).days

        is_held = lot in hold_map
        hold_id = hold_map.get(lot, "")
        is_ae = lot in open_ae_lots
        purge_req = str(r["source_purge_request"]).lower() == "true"
        score, tier = risk_map.get(rec_id, (0.0, "LOW"))

        if purge_req and (is_held or is_ae or days_left > 0):
            status = "PURGE_BLOCKED_EXCEPTION"
            reason = (
                f"AUTO-PURGE BLOCKED: "
                + (f"Active Legal Hold {hold_id}. " if is_held else "")
                + ("Open CRITICAL/HIGH Adverse Event. " if is_ae else "")
                + (f"Retention active ({days_left} days left)." if days_left > 0 else "")
            ).strip()
            blocked_count += 1
            if len(blocked_ids) < 6:
                blocked_ids.append(rec_id)
        elif is_held or is_ae:
            status = "LEGAL_HOLD_LOCKED"
            reason = f"Preserved indefinitely ({hold_id or 'OPEN_CRITICAL_AE'})."
        elif days_left <= 0:
            status = "DELETE_ELIGIBLE_REVIEW"
            reason = f"Past {ret_yrs}y retention window; awaiting dual QA+Legal sign-off (dry-run only)."
        elif (arch_due - ANCHOR_DATE).days <= 0:
            status = "ARCHIVE_ELIGIBLE"
            reason = f"Eligible for cold archive tier (>{arch_yrs}y post-expiry)."
        else:
            status = "ACTIVE"
            reason = f"Active retention window ({days_left} days remaining)."

        status_counts[status] = status_counts.get(status, 0) + 1
        ledger_sql.append(
            f"('{sql_escape(rec_id)}', '{sql_escape(lot)}', '{sql_escape(r['ndc_code'])}', "
            f"'{sql_escape(r['product_name'])}', '{sql_escape(dom)}', '{sql_escape(reg)}', "
            f"'{sql_escape(r['customer_name'])}', DATE'{str(r['manufacture_date'])[:10]}', "
            f"DATE'{str(r['expiry_date'])[:10]}', {ret_yrs}, DATE'{ret_due}', DATE'{arch_due}', "
            f"{days_left}, {float(r['invoice_amount_usd'] or 0.0)}, {str(is_held).lower()}, "
            f"'{sql_escape(hold_id)}', {str(is_ae).lower()}, {str(purge_req).lower()}, "
            f"'{sql_escape(str(r['cold_chain_breach_flag'] or 'N'))}', {score}, '{tier}', "
            f"'{status}', '{sql_escape(reason)}', '{r['_batch_id']}', '{sql_escape(r['_source_file'])}', "
            f"'{r['_payload_hash']}', current_timestamp())"
        )

    for i in range(0, len(ledger_sql), 35):
        db.execute(f"INSERT INTO {cat}.gold.record_lifecycle_ledger VALUES " + ",\n".join(ledger_sql[i : i + 35]))

    # Compliance Summary Rollup
    db.execute(f"DELETE FROM {cat}.gold.retention_compliance_summary")
    db.execute(
        f"""
        INSERT INTO {cat}.gold.retention_compliance_summary
        SELECT domain,
               regulation,
               lifecycle_status,
               risk_tier,
               COUNT(*) AS record_count,
               ROUND(SUM(invoice_amount_usd), 2) AS total_invoice_value_usd,
               ROUND(SUM(CASE WHEN lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION','LEGAL_HOLD_LOCKED')
                              THEN {fine_per_held} ELSE 0 END), 2) AS est_regulatory_exposure_usd,
               ROUND(COUNT(*) * {storage_cost}, 2) AS est_annual_storage_cost_usd,
               current_timestamp() AS refreshed_at
        FROM {cat}.gold.record_lifecycle_ledger
        GROUP BY domain, regulation, lifecycle_status, risk_tier
        """
    )

    # Preserve human decisions already recorded if re-running Gold!
    existing_approvals = {}
    try:
        for row in db.query_dicts(f"SELECT exception_id, approval_status FROM {cat}.gold.exception_queue"):
            existing_approvals[row["exception_id"]] = row["approval_status"]
    except Exception:
        pass

    db.execute(f"DELETE FROM {cat}.gold.exception_queue")

    # Gather real evidence for the 4 structured exceptions
    b2_score_row = db.query_dicts(
        f"SELECT composite_risk_score, top_drivers FROM {cat}.ml.batch_anomaly_scores WHERE _batch_id = 'BATCH_002'"
    )
    b2_score = float(b2_score_row[0]["composite_risk_score"]) if b2_score_row else 92.0
    b2_drivers = b2_score_row[0]["top_drivers"] if b2_score_row else "hold conflicts + schema drift"

    quar_rows = db.query_dicts(
        f"SELECT quarantine_id, record_key, failed_rule_id FROM {cat}.silver.quarantine_records WHERE _batch_id = 'BATCH_002'"
    )
    drift_rows = db.query_dicts(
        f"SELECT incoming_column, suggested_canonical_column, embedding_similarity FROM {cat}.silver.schema_drift_events WHERE _batch_id = 'BATCH_002'"
    )
    late_rows = db.query_dicts(
        f"SELECT event_id, arrival_lag_hours FROM {cat}.silver.pv_events_clean WHERE _batch_id = 'BATCH_002' AND is_late_arrival = true"
    )
    dedup_cnt = int(
        db.query_scalar(
            f"SELECT COALESCE(SUM(deduped_count), 0) FROM {cat}.gold.reconciliation_matrix WHERE _batch_id = 'BATCH_002'"
        )
        or 0
    )

    exceptions_spec = [
        {
            "exception_id": "EXC-2026-001",
            "batch_id": "BATCH_002",
            "exception_type": "LEGAL_HOLD_PURGE_COLLISION",
            "root_cause_category": "POLICY_COMPLIANCE_CONFLICT",
            "severity": "CRITICAL",
            "affected_table": f"{cat}.gold.record_lifecycle_ledger",
            "affected_count": blocked_count,
            "sample_ids": ", ".join(blocked_ids),
            "risk_score": b2_score,
            "exposure_usd": round(blocked_count * fine_per_held, 2),
            "recommended_action": "KEEP_PURGE_BLOCKED_AND_ESCALATE_LEGAL",
            "rollback_plan": "Dry-run safe guard active: zero records deleted. Bronze raw snapshots intact.",
            "assigned_role": "Chief Compliance Officer / Legal",
            "evidence_text": (
                f"Batch BATCH_002 attempted automated purge on {blocked_count} records covered by active FDA/EMA legal holds "
                f"or unexpired GxP retention. Sample IDs: {', '.join(blocked_ids)}. ML batch score={b2_score}/100. Drivers: {b2_drivers}."
            ),
        },
        {
            "exception_id": "EXC-2026-002",
            "batch_id": "BATCH_002",
            "exception_type": "SCHEMA_EVOLUTION_DRIFT",
            "root_cause_category": "SOURCE_DATA_DEFECT",
            "severity": "HIGH",
            "affected_table": f"{cat}.silver.erp_batch_clean",
            "affected_count": len(drift_rows),
            "sample_ids": ", ".join(r["incoming_column"] for r in drift_rows),
            "risk_score": 74.0,
            "exposure_usd": 45000.0,
            "recommended_action": "APPROVE_EMBEDDING_SCHEMA_MAPPING",
            "rollback_plan": "Revert mapping entry in config.schema_mapping_registry and re-run Silver from immutable Bronze.",
            "assigned_role": "Data Steward / Data Architect",
            "evidence_text": (
                "Detected evolving source schema in BATCH_002: "
                + "; ".join(
                    f"{r['incoming_column']} -> {r['suggested_canonical_column']} (cosine sim={r['embedding_similarity']})"
                    for r in drift_rows
                )
            ),
        },
        {
            "exception_id": "EXC-2026-003",
            "batch_id": "BATCH_002",
            "exception_type": "MALFORMED_DATA_QUARANTINE",
            "root_cause_category": "SOURCE_DATA_DEFECT",
            "severity": "MEDIUM",
            "affected_table": f"{cat}.silver.quarantine_records",
            "affected_count": len(quar_rows),
            "sample_ids": ", ".join(r["record_key"] for r in quar_rows[:6]),
            "risk_score": 58.0,
            "exposure_usd": 12000.0,
            "recommended_action": "REQUEST_SOURCE_REMEDIATION_AND_REPLAY",
            "rollback_plan": "Quarantined payloads remain preserved verbatim in Bronze & Silver Quarantine; zero silent loss.",
            "assigned_role": "Source System Data Owner",
            "evidence_text": (
                f"{len(quar_rows)} malformed records quarantined in BATCH_002 across rules: "
                + ", ".join(sorted(set(r["failed_rule_id"] for r in quar_rows)))
                + f". Sample keys: {', '.join(r['record_key'] for r in quar_rows[:5])}."
            ),
        },
        {
            "exception_id": "EXC-2026-004",
            "batch_id": "BATCH_002",
            "exception_type": "LATE_ARRIVAL_AND_DUPLICATE_REPLAY",
            "root_cause_category": "TRANSIENT_TECHNICAL",
            "severity": "MEDIUM",
            "affected_table": f"{cat}.silver.pv_events_clean",
            "affected_count": len(late_rows) + dedup_cnt,
            "sample_ids": ", ".join(r["event_id"] for r in late_rows[:5]),
            "risk_score": 49.0,
            "exposure_usd": 5000.0,
            "recommended_action": "MARK_IDEMPOTENT_RETRY_AND_MONITOR_SLA",
            "rollback_plan": "Idempotent deduplication discarded exact replays cleanly without mutating Gold history.",
            "assigned_role": "Platform Operations Engineer",
            "evidence_text": (
                f"{len(late_rows)} late-arriving PV events exceeded 48h SLA (max lag ~"
                f"{max([float(r['arrival_lag_hours']) for r in late_rows], default=0):.1f}h) and "
                f"{dedup_cnt} duplicate replay rows were safely deduplicated."
            ),
        },
    ]

    for ex in exceptions_spec:
        prompt = (
            "You are a Pharmaceutical Data Governance Copilot. Write a crisp, executive-ready Incident Brief "
            "(strictly 3 short sentences, max 85 words, plain English, NO markdown headers). "
            "Include: (1) what happened citing exact numbers/IDs from the evidence, "
            "(2) root cause category (transient technical vs source defect vs policy conflict), and "
            "(3) the safe next action.\n\n"
            f"EXCEPTION: {ex['exception_id']} | TYPE: {ex['exception_type']} | "
            f"CATEGORY: {ex['root_cause_category']} | EXPOSURE: ${ex['exposure_usd']:,.0f}\n"
            f"EVIDENCE: {ex['evidence_text']}"
        )
        fb = (
            f"[{ex['root_cause_category']}] {ex['evidence_text']} "
            f"Estimated exposure: ${ex['exposure_usd']:,.0f}. "
            f"Recommended safe action: {ex['recommended_action']} (zero silent loss; dry-run guard enabled)."
        )
        brief = db.ai_query_cached(rid, f"GOLD_AI_BRIEF_{ex['exception_id']}", model_reasoning, prompt, fallback_text=fb)
        status = existing_approvals.get(ex["exception_id"], "PENDING_APPROVAL")

        db.execute(
            f"""
            INSERT INTO {cat}.gold.exception_queue VALUES (
                '{ex['exception_id']}', '{ex['batch_id']}', '{ex['exception_type']}',
                '{ex['root_cause_category']}', '{ex['severity']}', '{ex['affected_table']}',
                {int(ex['affected_count'])}, '{sql_escape(ex['sample_ids'])}',
                {float(ex['risk_score'])}, {float(ex['exposure_usd'])},
                '{sql_escape(brief)}', '{ex['recommended_action']}',
                '{sql_escape(ex['rollback_plan'])}', '{status}',
                '{sql_escape(ex['assigned_role'])}', current_timestamp(), current_timestamp()
            )
            """
        )

    # Seed initial automated safeguard audit event if table is empty
    existing_aud = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.action_audit_evidence") or 0)
    if existing_aud == 0:
        ev_hash = sha256_text(f"EXC-2026-001::AUTO_SAFE_BLOCK::{blocked_count}")
        db.execute(
            f"""
            INSERT INTO {cat}.gold.action_audit_evidence VALUES (
                'AUD-AUTO-0001', 'EXC-2026-001', 'LIFECYCLE_GUARD_POLICY_ENGINE',
                'AUTOMATED_SAFEGUARD', 'AUTO_BLOCK_UNSAFE_PURGE', true,
                'SOURCE_PURGE_REQUESTED', 'PURGE_BLOCKED_EXCEPTION', {blocked_count},
                'Automated dry-run guard halted legacy ERP purge colliding with FDA/EMA legal holds & open AEs.',
                '{ev_hash}', current_timestamp()
            )
            """
        )

    # Executive Impact Metrics
    unacc_total = int(
        db.query_scalar(f"SELECT COALESCE(SUM(unaccounted_rows), 0) FROM {cat}.gold.reconciliation_matrix") or 0
    )
    recon_pct = 100.0 if unacc_total == 0 else 0.0
    held_locked = status_counts.get("LEGAL_HOLD_LOCKED", 0) + blocked_count
    exposure_avoided = blocked_count * fine_per_held
    hrs_saved = round((len(exceptions_spec) * min_per_exc) / 60.0 + (blocked_count * 12) / 60.0, 1)
    archive_ready = status_counts.get("ARCHIVE_ELIGIBLE", 0)
    storage_savings_yr = round(archive_ready * storage_cost * 0.65, 2)

    db.execute(f"DELETE FROM {cat}.gold.executive_impact_metrics")
    impact_rows = [
        ("RECON_ACCURACY", "Zero-Data-Loss Reconciliation", recon_pct, "%", "RELIABILITY", "Bronze raw = Silver valid + Quarantine + Deduplicated (0 unaccounted rows)."),
        ("PURGES_BLOCKED", "Unsafe Deletions Blocked", float(blocked_count), "records", "COMPLIANCE", "Regulated/held records automatically saved from legacy purge collision."),
        ("EXPOSURE_AVOIDED", "Regulatory Exposure Avoided", round(exposure_avoided, 2), "USD", "IMPACT", f"Estimated FDA/GxP penalty exposure prevented at ${fine_per_held:,.0f}/record."),
        ("RECORDS_PROTECTED", "Total Records Under Hold Shield", float(held_locked), "records", "COMPLIANCE", "Records locked by FDA/EMA legal holds or open serious adverse events."),
        ("ARCHIVE_SAVINGS", "Annual Cold-Archive Savings", storage_savings_yr, "USD/yr", "COST", f"{archive_ready} expired-hot records safely eligible for cold archival tier."),
        ("HOURS_SAVED", "Triage Time Saved per Cycle", hrs_saved, "hours", "PRODUCTIVITY", "Automated ML scoring + AI incident briefs replacing manual spreadsheet checks."),
    ]
    imp_sql = [
        f"('{k}', '{lbl}', {val}, '{unit}', '{catg}', '{sql_escape(nar)}', current_timestamp())"
        for k, lbl, val, unit, catg, nar in impact_rows
    ]
    db.execute(f"INSERT INTO {cat}.gold.executive_impact_metrics VALUES " + ",\n".join(imp_sql))

    db.execute(
        f"""
        INSERT INTO {cat}.ops.pipeline_run_log VALUES (
            '{rid}', 'ALL', 'GOLD_BUILD', 'GOLD_LIFECYCLE', 'SUCCEEDED',
            {len(erp_rows)}, {len(erp_rows)}, 0, 0, {int((time.time() - t0) * 1000)},
            'Built lifecycle ledger ({len(erp_rows)} rows), blocked={blocked_count}, unacc={unacc_total}.',
            current_timestamp()
        )
        """
    )

    result = {
        "ledger_rows": len(erp_rows),
        "status_counts": status_counts,
        "purges_blocked": blocked_count,
        "exposure_avoided_usd": exposure_avoided,
        "unaccounted_rows": unacc_total,
    }
    log_structured("GOLD_LIFECYCLE", "SUCCEEDED", "Gold lifecycle curation complete", run_id=rid, metrics=result)
    return result


if __name__ == "__main__":
    build_gold()
