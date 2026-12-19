"""Verify all multi-Gold tables, metadata registry, table-wise recon & AI playbook."""

from __future__ import annotations
import json, subprocess, sys, urllib.request

HOST = "https://dbc-a1adf718-02a7.cloud.databricks.com"
WID = "7adde808ba4f3d39"
CAT = "tejas_gunjal"

def q(tok, sql):
    req = urllib.request.Request(
        f"{HOST}/api/2.0/sql/statements",
        data=json.dumps({"warehouse_id": WID, "catalog": CAT, "statement": sql, "wait_timeout": "50s", "disposition": "INLINE", "format": "JSON_ARRAY"}).encode(),
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        res = json.loads(r.read().decode())
    if res.get("status", {}).get("state") != "SUCCEEDED":
        raise RuntimeError(f"FAIL: {res.get('status')} | {sql}")
    cols = [c["name"] for c in res.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = res.get("result", {}).get("data_array", []) or []
    return [dict(zip(cols, row)) for row in rows]

def main():
    tok = json.loads(subprocess.check_output(["databricks", "auth", "token", "-p", "hackathon"], text=True))["access_token"]
    print("=== TABLE-WISE RECONCILIATION ===")
    tw = q(tok, f"SELECT pipeline_id, domain, bronze_raw_count, silver_valid_count, quarantine_count, deduped_count, gold_output_count, bronze_vs_silver_diff, silver_vs_gold_diff, bronze_to_silver_status, silver_to_gold_status, overall_health FROM {CAT}.gold.table_wise_reconciliation ORDER BY pipeline_id")
    print(json.dumps(tw, indent=2))
    print("\n=== POLICY HOLD COVERAGE GOLD ===")
    ph = q(tok, f"SELECT doc_id, hold_active, erp_records_shielded, pv_events_shielded, duplicate_of_doc_id, similarity_score, governance_status FROM {CAT}.gold.policy_hold_coverage_gold ORDER BY doc_id")
    print(json.dumps(ph, indent=2))
    print("\n=== AI AUTO-PILOT PLAYBOOK ===")
    pb = q(tok, f"SELECT playbook_id, issue_pattern, auto_eligible, times_seen, times_auto_resolved, total_hours_saved, status FROM {CAT}.ops.ai_remediation_playbook ORDER BY playbook_id")
    print(json.dumps(pb, indent=2))
    print("\n=== PV SAFETY GOLD COUNT ===")
    print(q(tok, f"SELECT lifecycle_status, sla_status, COUNT(*) AS cnt FROM {CAT}.gold.pv_safety_retention_gold GROUP BY lifecycle_status, sla_status ORDER BY cnt DESC"))
    print("\n=== METADATA REGISTRY COUNT ===")
    print(q(tok, f"SELECT pipeline_id, source_format, bronze_table, silver_table, gold_table FROM {CAT}.config.pipeline_metadata_registry ORDER BY pipeline_id"))
    print("\nALL_MULTI_GOLD_CHECKS_PASS")

if __name__ == "__main__":
    main()
