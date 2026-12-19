# Databricks notebook source
# MAGIC %md
# MAGIC ### Parameterized Gold Notebook: ERP Retention, Archival & Deletion Ledger (`gold_erp_lifecycle`)
# MAGIC Applies retention, cold-archive, delete-review, and legal-hold override policies with full lineage & risk score.

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "PIPE-ERP-001")
dbutils.widgets.text("silver_table", f"{CATALOG}.silver.erp_batch_clean")
dbutils.widgets.text("gold_table", f"{CATALOG}.gold.record_lifecycle_ledger")
dbutils.widgets.text("run_id", new_run_id("GLD_ERP"))

pid = dbutils.widgets.get("pipeline_id")
stbl = dbutils.widgets.get("silver_table")
gtbl = dbutils.widgets.get("gold_table")
run_id = dbutils.widgets.get("run_id")

t0 = time.time()
ANCHOR = datetime(2026, 12, 19, tzinfo=timezone.utc).date()
pol_map = {r["domain"]: r for r in q_dicts(f"SELECT domain, regulation, retention_years, archive_after_years FROM {CATALOG}.config.retention_policy_rules")}
hold_map = {r["affected_lot_number"]: r["source_doc_id"] for r in q_dicts(f"SELECT DISTINCT affected_lot_number, source_doc_id FROM {CATALOG}.silver.policy_rules_active WHERE hold_active=true AND affected_lot_number IS NOT NULL")}
ae_lots = {r["lot_number"] for r in q_dicts(f"SELECT DISTINCT lot_number FROM {CATALOG}.silver.pv_events_clean WHERE open_investigation=true AND severity IN ('HIGH','CRITICAL')")}
erp = q_dicts(f"SELECT * FROM {stbl} ORDER BY record_id")

spark.sql(f"DELETE FROM {gtbl}")
spark.sql(f"DELETE FROM {CATALOG}.ml.record_purge_risk_scores")
lvals, mvals, counts = [], [], {}

for r in erp:
    p = pol_map.get(r["domain"], {"regulation": "FDA 21 CFR Part 211", "retention_years": 7, "archive_after_years": 3})
    ry, ay, reg = int(p["retention_years"]), int(p["archive_after_years"]), p["regulation"]
    mfg = r["manufacture_date"] if hasattr(r["manufacture_date"], "year") else datetime.strptime(str(r["manufacture_date"])[:10], "%Y-%m-%d").date()
    exp = r["expiry_date"] if hasattr(r["expiry_date"], "year") else datetime.strptime(str(r["expiry_date"])[:10], "%Y-%m-%d").date()
    ret_due, arch_due = exp.replace(year=exp.year + ry), exp.replace(year=exp.year + ay)
    dleft = (ret_due - ANCHOR).days
    lot = r["lot_number"]
    ih, hid, ia, pr = (lot in hold_map), hold_map.get(lot, ""), (lot in ae_lots), bool(r["source_purge_request"])
    mqa, br = (not bool(r["qa_signature_present"])), (str(r["cold_chain_breach_flag"] or "N").upper() == "Y")

    sc, rs = 0.0, []
    if ih: sc += 45; rs.append(f"ACTIVE_HOLD:{hid}(+45)")
    if ia: sc += 25; rs.append("OPEN_CRITICAL_AE(+25)")
    if pr and (ih or ia or dleft > 0): sc += 20; rs.append("PURGE_COLLISION(+20)")
    if mqa: sc += 10; rs.append("MISSING_QA_SIG(+10)")
    if br: sc += 5; rs.append("COLD_CHAIN_BREACH(+5)")
    sc = min(100.0, sc)
    tier = "CRITICAL" if sc >= 75 else ("HIGH" if sc >= 50 else ("MEDIUM" if sc >= 25 else "LOW"))

    if pr and (ih or ia or dleft > 0):
        st = "PURGE_BLOCKED_EXCEPTION"
        rsn = ("AUTO-PURGE BLOCKED: " + (f"Hold {hid}. " if ih else "") + ("Open serious AE. " if ia else "") + (f"{dleft}d retention remaining." if dleft > 0 else "")).strip()
    elif ih or ia:
        st = "LEGAL_HOLD_LOCKED"
        rsn = f"Indefinite preservation ({hid or 'OPEN_SERIOUS_AE'})."
    elif dleft <= 0:
        st = "DELETE_ELIGIBLE_REVIEW"
        rsn = f"Past {ry}y retention; awaits dual QA+Legal sign-off (dry-run only)."
    elif (arch_due - ANCHOR).days <= 0:
        st = "ARCHIVE_ELIGIBLE"
        rsn = f"Eligible for cold archive (>{ay}y past expiry)."
    else:
        st = "ACTIVE"
        rsn = f"Within active retention window ({dleft}d remaining)."

    counts[st] = counts.get(st, 0) + 1
    lvals.append(f"('{sql_esc(r['record_id'])}', '{sql_esc(lot)}', '{sql_esc(r['ndc_code'])}', '{sql_esc(r['product_name'])}', '{sql_esc(r['domain'])}', '{sql_esc(reg)}', '{sql_esc(r['customer_name'])}', DATE'{mfg}', DATE'{exp}', {ry}, DATE'{ret_due}', DATE'{arch_due}', {dleft}, {float(r['invoice_amount_usd'])}, {str(ih).lower()}, '{sql_esc(hid)}', {str(ia).lower()}, {str(pr).lower()}, '{sql_esc(str(r['cold_chain_breach_flag'] or 'N'))}', {sc}, '{tier}', '{st}', '{sql_esc(rsn)}', '{r['_batch_id']}', '{sql_esc(r['_source_file'])}', '{r['_payload_hash']}', current_timestamp())")
    mvals.append(f"('{sql_esc(r['record_id'])}', '{sql_esc(lot)}', '{r['_batch_id']}', {sc}, '{tier}', {str(ih).lower()}, {str(ia).lower()}, {str(mqa).lower()}, {dleft}, '{sql_esc('; '.join(rs) or 'NORMAL')}', current_timestamp())")

if lvals: spark.sql(f"INSERT INTO {gtbl} VALUES " + ",".join(lvals))
if mvals: spark.sql(f"INSERT INTO {CATALOG}.ml.record_purge_risk_scores VALUES " + ",".join(mvals))

spark.sql(f"DELETE FROM {CATALOG}.gold.retention_compliance_summary")
spark.sql(f"INSERT INTO {CATALOG}.gold.retention_compliance_summary SELECT domain, regulation, lifecycle_status, risk_tier, COUNT(*), ROUND(SUM(invoice_amount_usd),2), ROUND(SUM(CASE WHEN lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION','LEGAL_HOLD_LOCKED') THEN 25000 ELSE 0 END),2), ROUND(COUNT(*)*1.85,2), current_timestamp() FROM {gtbl} GROUP BY domain, regulation, lifecycle_status, risk_tier")
log_run(run_id, pid, "GOLD", "GOLD_ERP_LIFECYCLE", "SUCCEEDED", len(erp), len(lvals), 0, 0, int((time.time()-t0)*1000), json.dumps(counts))
dbutils.notebook.exit(json.dumps(counts))
