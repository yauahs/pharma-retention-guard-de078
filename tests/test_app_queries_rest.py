"""Test every SQL query & REST Bearer auth path used by app/app.py against live Databricks."""

from __future__ import annotations

import json
import subprocess
import sys
import urllib.request

HOST = "https://dbc-a1adf718-02a7.cloud.databricks.com"
WAREHOUSE_ID = "7adde808ba4f3d39"
CAT = "tejas_gunjal"


def run_query(tok: str, sql: str) -> dict:
    req = urllib.request.Request(
        f"{HOST}/api/2.0/sql/statements",
        data=json.dumps(
            {
                "warehouse_id": WAREHOUSE_ID,
                "catalog": CAT,
                "statement": sql,
                "wait_timeout": "50s",
                "disposition": "INLINE",
                "format": "JSON_ARRAY",
            }
        ).encode("utf-8"),
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> None:
    tok_out = subprocess.check_output(["databricks", "auth", "token", "-p", "hackathon"], text=True)
    tok = json.loads(tok_out)["access_token"]

    queries = {
        "SIDEBAR_BUDGET": f"SELECT COALESCE(SUM(est_cost_usd),0) AS spend_usd, COUNT(*) AS total_calls, SUM(CASE WHEN cache_hit THEN 1 ELSE 0 END) AS cache_hits FROM {CAT}.ops.ai_usage_log",
        "TAB1_IMPACT": f"SELECT * FROM {CAT}.gold.executive_impact_metrics",
        "TAB1_ML": f"SELECT * FROM {CAT}.ml.batch_anomaly_scores ORDER BY _batch_id",
        "TAB1_LC": f"SELECT lifecycle_status, SUM(record_count) AS records FROM {CAT}.gold.retention_compliance_summary GROUP BY lifecycle_status ORDER BY records DESC",
        "TAB1_DOM": f"SELECT domain, regulation, SUM(record_count) AS records, ROUND(SUM(total_invoice_value_usd),2) AS invoice_value_usd, ROUND(SUM(est_regulatory_exposure_usd),2) AS reg_exposure_usd FROM {CAT}.gold.retention_compliance_summary GROUP BY domain, regulation ORDER BY reg_exposure_usd DESC",
        "TAB2_EXC": f"SELECT * FROM {CAT}.gold.exception_queue ORDER BY risk_score DESC",
        "TAB2_AUD": f"SELECT * FROM {CAT}.gold.action_audit_evidence ORDER BY action_ts DESC",
        "TAB3_IDS": f"SELECT record_id, lot_number, lifecycle_status, purge_risk_score FROM {CAT}.gold.record_lifecycle_ledger ORDER BY CASE WHEN lifecycle_status = 'PURGE_BLOCKED_EXCEPTION' THEN 0 ELSE 1 END, CAST(purge_risk_score AS DOUBLE) DESC LIMIT 5",
        "TAB4_RECON": f"SELECT * FROM {CAT}.gold.reconciliation_matrix ORDER BY _batch_id, source_table",
        "TAB4_DRIFT": f"SELECT * FROM {CAT}.silver.schema_drift_events ORDER BY _batch_id",
        "TAB4_EVAL": f"SELECT * FROM {CAT}.ml.model_evaluation_metrics",
        "TAB4_DOCS": f"SELECT doc_id, _batch_id, doc_type, ai_classification, hold_active, retention_years, affected_lots_csv, similarity_to_existing_doc_id, similarity_score, model_used FROM {CAT}.bronze.ai_document_extractions ORDER BY _batch_id, doc_id",
        "TAB4_QUAR": f"SELECT quarantine_id, _batch_id, source_table, record_key, failed_rule_id, dimension, severity, failure_reason, suggested_fix FROM {CAT}.silver.quarantine_records",
        "TAB4_LOGS": f"SELECT * FROM {CAT}.ops.pipeline_run_log ORDER BY logged_at DESC LIMIT 20",
    }

    fails = 0
    for name, sql in queries.items():
        r = run_query(tok, sql)
        state = r.get("status", {}).get("state")
        rows = r.get("result", {}).get("data_array", []) or []
        cols = r.get("manifest", {}).get("schema", {}).get("columns", []) or []
        if state == "SUCCEEDED":
            print(f"[PASS] {name}: rows={len(rows)}, cols={len(cols)}")
        else:
            fails += 1
            print(f"[FAIL] {name}: {r.get('status')}")

    print(f"\nREST Bearer Test Result: {len(queries) - fails}/{len(queries)} PASS")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
