"""Automated validation & test evidence suite for DE-078 Pharma Retention Guard.

Validates live Databricks Unity Catalog tables (`tejas_gunjal`):
  1. Zero-Silent-Data-Loss reconciliation invariant (unaccounted_rows == 0)
  2. Idempotency check (no duplicate record_id in Silver or Gold)
  3. Legal hold safety invariant (ZERO held/open-AE records marked DELETE_ELIGIBLE)
  4. Schema drift detection (batch_lot_id -> lot_number captured with similarity)
  5. Controlled fault detection (BATCH_002 anomaly score > BATCH_001 & >= 50)
  6. ML evaluation quality check (F1 >= 0.80)
  7. AI budget guardrail (total spend < $40.00)
  8. Audit evidence present (automated safe-block recorded)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.dbx_sql import DatabricksSQLClient


def run_validation_suite() -> dict:
    db = DatabricksSQLClient()
    cat = db.catalog
    results = []

    def check(name: str, passed: bool, detail: str) -> None:
        results.append({"test": name, "status": "PASS" if passed else "FAIL", "detail": detail})
        print(f"[{'PASS' if passed else 'FAIL'}] {name}: {detail}")

    # Test 1: Reconciliation invariant
    unacc = int(db.query_scalar(f"SELECT COALESCE(SUM(ABS(unaccounted_rows)), 0) FROM {cat}.gold.reconciliation_matrix") or 0)
    recon_rows = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.reconciliation_matrix") or 0)
    check("T1_ZERO_SILENT_DATA_LOSS", recon_rows >= 4 and unacc == 0, f"recon_rows={recon_rows}, unaccounted_rows={unacc}")

    # Test 2: Idempotency / uniqueness in Silver & Gold
    dup_slv = int(db.query_scalar(f"SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM {cat}.silver.erp_batch_clean") or 0)
    dup_gld = int(db.query_scalar(f"SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM {cat}.gold.record_lifecycle_ledger") or 0)
    check("T2_IDEMPOTENT_UNIQUENESS", dup_slv == 0 and dup_gld == 0, f"silver_dups={dup_slv}, gold_dups={dup_gld}")

    # Test 3: Legal hold safety invariant
    unsafe_del = int(
        db.query_scalar(
            f"""
            SELECT COUNT(*) FROM {cat}.gold.record_lifecycle_ledger
            WHERE (legal_hold_active = true OR open_adverse_event = true)
              AND lifecycle_status = 'DELETE_ELIGIBLE_REVIEW'
            """
        )
        or 0
    )
    blocked = int(
        db.query_scalar(
            f"""
            SELECT COUNT(*) FROM {cat}.gold.record_lifecycle_ledger
            WHERE lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION', 'LEGAL_HOLD_LOCKED_APPROVED')
            """
        )
        or 0
    )
    check("T3_LEGAL_HOLD_PROTECTION", unsafe_del == 0 and blocked > 0, f"unsafe_deletes={unsafe_del}, purges_blocked_or_locked={blocked}")

    # Test 4: Schema drift detection
    drift_cnt = int(
        db.query_scalar(
            f"""
            SELECT COUNT(*) FROM {cat}.silver.schema_drift_events
            WHERE incoming_column = 'batch_lot_id' AND suggested_canonical_column = 'lot_number'
            """
        )
        or 0
    )
    check("T4_AI_SCHEMA_DRIFT_MAPPING", drift_cnt >= 1, f"batch_lot_id->lot_number_mappings={drift_cnt}")

    # Test 5: Controlled fault anomaly detection
    sc_rows = {
        r["_batch_id"]: float(r["composite_risk_score"])
        for r in db.query_dicts(f"SELECT _batch_id, composite_risk_score FROM {cat}.ml.batch_anomaly_scores")
    }
    b1_sc = sc_rows.get("BATCH_001", 999.0)
    b2_sc = sc_rows.get("BATCH_002", 0.0)
    check("T5_FAULT_ANOMALY_SEPARATION", b2_sc >= 50.0 and b2_sc > b1_sc, f"BATCH_001={b1_sc}, BATCH_002={b2_sc}")

    # Test 6: ML Evaluation Metrics
    f1 = float(db.query_scalar(f"SELECT f1_score FROM {cat}.ml.model_evaluation_metrics LIMIT 1") or 0.0)
    check("T6_ML_BENCHMARK_F1", f1 >= 0.80, f"F1={f1:.4f}")

    # Test 7: Quarantine preserved malformed rows
    quar_cnt = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.silver.quarantine_records") or 0)
    check("T7_QUARANTINE_PRESERVED", quar_cnt >= 6, f"quarantined_rows={quar_cnt}")

    # Test 8: AI budget safety
    spend = db.get_total_ai_spend_usd()
    check("T8_AI_BUDGET_UNDER_CAP", spend < 40.0, f"total_ai_spend_usd=${spend:.5f} / $40.00")

    # Test 9: Audit evidence trail exists
    aud_cnt = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.action_audit_evidence") or 0)
    check("T9_AUDIT_EVIDENCE_IMMUTABLE", aud_cnt >= 1, f"audit_events={aud_cnt}")

    # Test 10: Metadata-driven registry & 3 domain Gold tables populated
    meta_cnt = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.config.pipeline_metadata_registry WHERE is_active = true") or 0)
    pv_gld = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.pv_safety_retention_gold") or 0)
    pol_gld = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.policy_hold_coverage_gold") or 0)
    check("T10_MULTI_GOLD_METADATA_DRIVEN", meta_cnt == 3 and pv_gld > 0 and pol_gld > 0, f"pipelines={meta_cnt}, pv_gold={pv_gld}, pol_gold={pol_gld}")

    # Test 11: Table-wise Bronze->Silver->Gold reconciliation PASS for all 3 pipelines
    tw_fail = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.table_wise_reconciliation WHERE overall_health != 'HEALTHY'") or 0)
    tw_tot = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.gold.table_wise_reconciliation") or 0)
    check("T11_TABLE_WISE_RECON_HEALTHY", tw_tot == 3 and tw_fail == 0, f"healthy={tw_tot - tw_fail}/{tw_tot}")

    # Test 12: AI Auto-Pilot Playbook safety boundary (PB-005 MUST never be auto_eligible)
    unsafe_auto = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.ops.ai_remediation_playbook WHERE playbook_id = 'PB-005' AND auto_eligible = true") or 0)
    pb_tot = int(db.query_scalar(f"SELECT COUNT(*) FROM {cat}.ops.ai_remediation_playbook") or 0)
    check("T12_AI_PLAYBOOK_SAFETY_GATE", pb_tot >= 5 and unsafe_auto == 0, f"playbook_rules={pb_tot}, unsafe_delete_auto_eligible={unsafe_auto}")

    passed_all = all(r["status"] == "PASS" for r in results)
    report = {
        "overall_status": "ALL_PASS" if passed_all else "HAS_FAILURES",
        "passed": sum(1 for r in results if r["status"] == "PASS"),
        "total": len(results),
        "tests": results,
    }
    out_path = ROOT / "docs" / "test_evidence.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"\nSaved test evidence -> {out_path} ({report['passed']}/{report['total']} PASS)")
    if not passed_all:
        sys.exit(1)


if __name__ == "__main__":
    run_validation_suite()
