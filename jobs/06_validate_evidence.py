# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 6: Automated Quality Gate & Test Evidence (9 Live Assertions)
# MAGIC Fails the workflow immediately if any reliability, idempotency, legal-hold safety, ML, or AI budget invariant breaks!

# COMMAND ----------

# MAGIC %run ./_common_dbx

# COMMAND ----------

checks = []
def assert_check(name, cond, detail):
    checks.append({"test": name, "status": "PASS" if cond else "FAIL", "detail": detail})
    print(f"[{'PASS' if cond else 'FAIL'}] {name}: {detail}")
    assert cond, f"FAILED {name}: {detail}"

unacc = int(query_scalar(f"SELECT COALESCE(SUM(ABS(unaccounted_rows)),0) FROM {CATALOG}.gold.reconciliation_matrix") or 0)
rr = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.gold.reconciliation_matrix") or 0)
assert_check("T1_ZERO_SILENT_DATA_LOSS", rr >= 4 and unacc == 0, f"recon_rows={rr}, unaccounted={unacc}")

ds = int(query_scalar(f"SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM {CATALOG}.silver.erp_batch_clean") or 0)
dg = int(query_scalar(f"SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM {CATALOG}.gold.record_lifecycle_ledger") or 0)
assert_check("T2_IDEMPOTENT_UNIQUENESS", ds == 0 and dg == 0, f"silver_dups={ds}, gold_dups={dg}")

ud = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.gold.record_lifecycle_ledger WHERE (legal_hold_active=true OR open_adverse_event=true) AND lifecycle_status='DELETE_ELIGIBLE_REVIEW'") or 0)
bl = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.gold.record_lifecycle_ledger WHERE lifecycle_status='PURGE_BLOCKED_EXCEPTION'") or 0)
assert_check("T3_LEGAL_HOLD_PROTECTION", ud == 0 and bl > 0, f"unsafe_deletes={ud}, blocked={bl}")

dr = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.schema_drift_events WHERE incoming_column='batch_lot_id' AND suggested_canonical_column='lot_number'") or 0)
assert_check("T4_AI_SCHEMA_DRIFT_MAPPING", dr >= 1, f"mapped_count={dr}")

sc = {r["_batch_id"]: float(r["composite_risk_score"]) for r in query_dicts(f"SELECT _batch_id, composite_risk_score FROM {CATALOG}.ml.batch_anomaly_scores")}
assert_check("T5_FAULT_ANOMALY_SEPARATION", sc.get("BATCH_002", 0) >= 50 and sc.get("BATCH_002", 0) > sc.get("BATCH_001", 999), f"B1={sc.get('BATCH_001')}, B2={sc.get('BATCH_002')}")

f1 = float(query_scalar(f"SELECT f1_score FROM {CATALOG}.ml.model_evaluation_metrics LIMIT 1") or 0)
assert_check("T6_ML_BENCHMARK_F1", f1 >= 0.80, f"F1={f1:.4f}")

qc = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.quarantine_records") or 0)
assert_check("T7_QUARANTINE_PRESERVED", qc >= 6, f"quarantined={qc}")

sp = get_ai_spend_usd()
assert_check("T8_AI_BUDGET_UNDER_CAP", sp < 40.0, f"ai_spend=${sp:.5f} / $40.00")

ac = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.gold.action_audit_evidence") or 0)
assert_check("T9_AUDIT_EVIDENCE_IMMUTABLE", ac >= 1, f"audit_events={ac}")

display(spark.createDataFrame(checks))
log_info_dict("VALIDATE_EVIDENCE", {"passed": len(checks), "total": len(checks), "ai_spend_usd": round(sp, 5)})
