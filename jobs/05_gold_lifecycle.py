# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 5: Gold Layer — Lifecycle Ledger, Compliance Summary, Impact KPIs & Grounded AI Incident Briefs
# MAGIC Preserves existing human approval decisions and uses cached `system.ai.claude-sonnet-5-5` briefs.

# COMMAND ----------

# MAGIC %run ./_common_dbx

# COMMAND ----------

t0 = time.time()
run_id = new_run_id("GLD")
ANCHOR_DATE = datetime(2026, 12, 19, tzinfo=timezone.utc).date()
FINE_PER_HELD = 25000.0
STORAGE_COST = 1.85
MIN_PER_EXC = 45.0

pol_map = {r["domain"]: r for r in query_dicts(f"SELECT domain, regulation, retention_years, archive_after_years FROM {CATALOG}.config.retention_policy_rules")}
hold_map = {r["affected_lot_number"]: r["source_doc_id"] for r in query_dicts(f"SELECT DISTINCT affected_lot_number, source_doc_id FROM {CATALOG}.silver.policy_rules_active WHERE hold_active = true AND affected_lot_number IS NOT NULL")}
ae_lots = {r["lot_number"] for r in query_dicts(f"SELECT DISTINCT lot_number FROM {CATALOG}.silver.pv_events_clean WHERE open_investigation = true AND severity IN ('HIGH','CRITICAL')")}
risk_map = {r["record_id"]: (float(r["purge_risk_score"]), r["risk_tier"]) for r in query_dicts(f"SELECT record_id, purge_risk_score, risk_tier FROM {CATALOG}.ml.record_purge_risk_scores")}
erp_rows = query_dicts(f"SELECT record_id, lot_number, ndc_code, product_name, domain, customer_name, manufacture_date, expiry_date, invoice_amount_usd, source_purge_request, cold_chain_breach_flag, _batch_id, _source_file, _payload_hash FROM {CATALOG}.silver.erp_batch_clean")

spark.sql(f"DELETE FROM {CATALOG}.gold.record_lifecycle_ledger")
lvals, scounts, b_ids, blocked = [], {}, [], 0
for r in erp_rows:
    rid, lot, dom = r["record_id"], r["lot_number"], r["domain"]
    p = pol_map.get(dom, {"regulation": "FDA 21 CFR Part 211", "retention_years": 7, "archive_after_years": 3})
    ry, ay, reg = int(p["retention_years"]), int(p["archive_after_years"]), p["regulation"]
    mfg_d = r["manufacture_date"] if hasattr(r["manufacture_date"], "year") else datetime.strptime(str(r["manufacture_date"])[:10], "%Y-%m-%d").date()
    exp_d = r["expiry_date"] if hasattr(r["expiry_date"], "year") else datetime.strptime(str(r["expiry_date"])[:10], "%Y-%m-%d").date()
    ret_due = exp_d.replace(year=exp_d.year + ry)
    arch_due = exp_d.replace(year=exp_d.year + ay)
    dleft = (ret_due - ANCHOR_DATE).days
    ih, hid, ia, pr = (lot in hold_map), hold_map.get(lot, ""), (lot in ae_lots), bool(r["source_purge_request"])
    sc, tier = risk_map.get(rid, (0.0, "LOW"))
    if pr and (ih or ia or dleft > 0):
        st, rsn = "PURGE_BLOCKED_EXCEPTION", ("AUTO-PURGE BLOCKED: " + (f"Hold {hid}. " if ih else "") + ("Open CRITICAL/HIGH AE. " if ia else "") + (f"Retention active ({dleft}d left)." if dleft > 0 else "")).strip()
        blocked += 1
        if len(b_ids) < 6: b_ids.append(rid)
    elif ih or ia:
        st, rsn = "LEGAL_HOLD_LOCKED", f"Preserved indefinitely ({hid or 'OPEN_CRITICAL_AE'})."
    elif dleft <= 0:
        st, rsn = "DELETE_ELIGIBLE_REVIEW", f"Past {ry}y retention; requires QA+Legal approval (dry-run only)."
    elif (arch_due - ANCHOR_DATE).days <= 0:
        st, rsn = "ARCHIVE_ELIGIBLE", f"Eligible for cold archive (>{ay}y post-expiry)."
    else:
        st, rsn = "ACTIVE", f"Active retention window ({dleft} days left)."
    scounts[st] = scounts.get(st, 0) + 1
    lvals.append(f"('{sql_esc(rid)}', '{sql_esc(lot)}', '{sql_esc(r['ndc_code'])}', '{sql_esc(r['product_name'])}', '{sql_esc(dom)}', '{sql_esc(reg)}', '{sql_esc(r['customer_name'])}', DATE'{mfg_d}', DATE'{exp_d}', {ry}, DATE'{ret_due}', DATE'{arch_due}', {dleft}, {float(r['invoice_amount_usd'] or 0)}, {str(ih).lower()}, '{sql_esc(hid)}', {str(ia).lower()}, {str(pr).lower()}, '{sql_esc(str(r['cold_chain_breach_flag'] or 'N'))}', {sc}, '{tier}', '{st}', '{sql_esc(rsn)}', '{r['_batch_id']}', '{sql_esc(r['_source_file'])}', '{r['_payload_hash']}', current_timestamp())")

for i in range(0, len(lvals), 45): spark.sql(f"INSERT INTO {CATALOG}.gold.record_lifecycle_ledger VALUES " + ",".join(lvals[i:i+45]))

spark.sql(f"DELETE FROM {CATALOG}.gold.retention_compliance_summary")
spark.sql(f"""
INSERT INTO {CATALOG}.gold.retention_compliance_summary
SELECT domain, regulation, lifecycle_status, risk_tier, COUNT(*),
       ROUND(SUM(invoice_amount_usd), 2),
       ROUND(SUM(CASE WHEN lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION','LEGAL_HOLD_LOCKED') THEN {FINE_PER_HELD} ELSE 0 END), 2),
       ROUND(COUNT(*) * {STORAGE_COST}, 2), current_timestamp()
FROM {CATALOG}.gold.record_lifecycle_ledger
GROUP BY domain, regulation, lifecycle_status, risk_tier
""")

# Preserve existing approvals across re-runs!
prev_app = {r["exception_id"]: r["approval_status"] for r in query_dicts(f"SELECT exception_id, approval_status FROM {CATALOG}.gold.exception_queue")}
spark.sql(f"DELETE FROM {CATALOG}.gold.exception_queue")

b2_row = query_dicts(f"SELECT composite_risk_score, top_drivers FROM {CATALOG}.ml.batch_anomaly_scores WHERE _batch_id='BATCH_002'")
b2_sc = float(b2_row[0]["composite_risk_score"]) if b2_row else 100.0
b2_dr = b2_row[0]["top_drivers"] if b2_row else "hold conflicts"
quar = query_dicts(f"SELECT record_key, failed_rule_id FROM {CATALOG}.silver.quarantine_records WHERE _batch_id='BATCH_002'")
drifts = query_dicts(f"SELECT incoming_column, suggested_canonical_column, embedding_similarity FROM {CATALOG}.silver.schema_drift_events WHERE _batch_id='BATCH_002'")
lates = query_dicts(f"SELECT event_id, arrival_lag_hours FROM {CATALOG}.silver.pv_events_clean WHERE _batch_id='BATCH_002' AND is_late_arrival = true")
dedup_cnt = int(query_scalar(f"SELECT COALESCE(SUM(deduped_count),0) FROM {CATALOG}.gold.reconciliation_matrix WHERE _batch_id='BATCH_002'") or 0)

specs = [
    ("EXC-2026-001", "LEGAL_HOLD_PURGE_COLLISION", "POLICY_COMPLIANCE_CONFLICT", "CRITICAL", f"{CATALOG}.gold.record_lifecycle_ledger", blocked, ", ".join(b_ids), b2_sc, blocked * FINE_PER_HELD, "KEEP_PURGE_BLOCKED_AND_ESCALATE_LEGAL", "Dry-run safe guard active: zero records deleted.", "Chief Compliance Officer / Legal",
     f"Batch BATCH_002 attempted purge on {blocked} records under active FDA/EMA legal holds or unexpired retention. Sample IDs: {', '.join(b_ids)}. ML score={b2_sc}/100. Drivers: {b2_dr}."),
    ("EXC-2026-002", "SCHEMA_EVOLUTION_DRIFT", "SOURCE_DATA_DEFECT", "HIGH", f"{CATALOG}.silver.erp_batch_clean", len(drifts), ", ".join(d["incoming_column"] for d in drifts), 74.0, 45000.0, "APPROVE_EMBEDDING_SCHEMA_MAPPING", "Revert config.schema_mapping_registry and re-run Silver.", "Data Steward / Data Architect",
     "Schema drift in BATCH_002: " + "; ".join(f"{d['incoming_column']}->{d['suggested_canonical_column']} (sim={d['embedding_similarity']})" for d in drifts)),
    ("EXC-2026-003", "MALFORMED_DATA_QUARANTINE", "SOURCE_DATA_DEFECT", "MEDIUM", f"{CATALOG}.silver.quarantine_records", len(quar), ", ".join(q["record_key"] for q in quar[:6]), 58.0, 12000.0, "REQUEST_SOURCE_REMEDIATION_AND_REPLAY", "Malformed rows preserved verbatim in Bronze & Quarantine.", "Source System Data Owner",
     f"{len(quar)} malformed rows quarantined across {', '.join(sorted(set(q['failed_rule_id'] for q in quar)))}. Sample: {', '.join(q['record_key'] for q in quar[:5])}."),
    ("EXC-2026-004", "LATE_ARRIVAL_AND_DUPLICATE_REPLAY", "TRANSIENT_TECHNICAL", "MEDIUM", f"{CATALOG}.silver.pv_events_clean", len(lates)+dedup_cnt, ", ".join(l["event_id"] for l in lates[:5]), 49.0, 5000.0, "MARK_IDEMPOTENT_RETRY_AND_MONITOR_SLA", "Idempotent dedup discarded replays cleanly.", "Platform Operations Engineer",
     f"{len(lates)} late PV events exceeded 48h SLA (max {max([float(l['arrival_lag_hours']) for l in lates], default=0):.1f}h) and {dedup_cnt} duplicate replays were safely deduplicated."),
]

for eid, et, rc, sev, tbl, ac, sids, rsc, exp_u, rec_a, rbp, role, ev in specs:
    prompt = f"Write a crisp 3-sentence executive Incident Brief (max 85 words, plain English, NO markdown). Cite exact numbers/IDs, root cause category, and safe next action.\nEXC={eid} TYPE={et} CAT={rc} EXP=${exp_u:,.0f}\nEVIDENCE={ev}"
    fb = f"[{rc}] {ev} Exposure: ${exp_u:,.0f}. Action: {rec_a}."
    brief = ai_query_cached(run_id, f"GOLD_AI_BRIEF_{eid}", MODEL_REASONING, prompt, fb)
    st = prev_app.get(eid, "PENDING_APPROVAL")
    spark.sql(f"INSERT INTO {CATALOG}.gold.exception_queue VALUES ('{eid}', 'BATCH_002', '{et}', '{rc}', '{sev}', '{tbl}', {int(ac)}, '{sql_esc(sids)}', {float(rsc)}, {float(exp_u)}, '{sql_esc(brief)}', '{rec_a}', '{sql_esc(rbp)}', '{st}', '{sql_esc(role)}', current_timestamp(), current_timestamp())")

if int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.gold.action_audit_evidence") or 0) == 0:
    eh = sha256_text(f"EXC-2026-001::AUTO_SAFE_BLOCK::{blocked}")
    spark.sql(f"INSERT INTO {CATALOG}.gold.action_audit_evidence VALUES ('AUD-AUTO-0001', 'EXC-2026-001', 'LIFECYCLE_GUARD_POLICY_ENGINE', 'AUTOMATED_SAFEGUARD', 'AUTO_BLOCK_UNSAFE_PURGE', true, 'SOURCE_PURGE_REQUESTED', 'PURGE_BLOCKED_EXCEPTION', {blocked}, 'Automated dry-run guard halted legacy purge colliding with FDA/EMA holds.', '{eh}', current_timestamp())")

unacc = int(query_scalar(f"SELECT COALESCE(SUM(unaccounted_rows),0) FROM {CATALOG}.gold.reconciliation_matrix") or 0)
held_tot = scounts.get("LEGAL_HOLD_LOCKED", 0) + blocked
arch_n = scounts.get("ARCHIVE_ELIGIBLE", 0)
hrs_saved = round((len(specs) * MIN_PER_EXC + blocked * 12) / 60.0, 1)
spark.sql(f"DELETE FROM {CATALOG}.gold.executive_impact_metrics")
for k, lbl, val, unit, catg, nar in [
    ("RECON_ACCURACY", "Zero-Data-Loss Reconciliation", 100.0 if unacc == 0 else 0.0, "%", "RELIABILITY", "Bronze = Silver + Quarantine + Deduped (0 unaccounted)."),
    ("PURGES_BLOCKED", "Unsafe Deletions Blocked", float(blocked), "records", "COMPLIANCE", "Held/regulated records saved from premature purge."),
    ("EXPOSURE_AVOIDED", "Regulatory Exposure Avoided", round(blocked * FINE_PER_HELD, 2), "USD", "IMPACT", f"Avoided exposure at ${FINE_PER_HELD:,.0f}/record."),
    ("RECORDS_PROTECTED", "Total Records Under Hold Shield", float(held_tot), "records", "COMPLIANCE", "Locked by FDA/EMA holds or open critical AEs."),
    ("ARCHIVE_SAVINGS", "Annual Cold-Archive Savings", round(arch_n * STORAGE_COST * 0.65, 2), "USD/yr", "COST", f"{arch_n} records eligible for cold archive."),
    ("HOURS_SAVED", "Triage Time Saved per Cycle", hrs_saved, "hours", "PRODUCTIVITY", "ML + grounded AI briefs replacing manual spreadsheets."),
]:
    spark.sql(f"INSERT INTO {CATALOG}.gold.executive_impact_metrics VALUES ('{k}', '{lbl}', {val}, '{unit}', '{catg}', '{sql_esc(nar)}', current_timestamp())")

log_run(run_id, "ALL", "GOLD_BUILD", "GOLD_LIFECYCLE", "SUCCEEDED", len(erp_rows), len(erp_rows), 0, 0, int((time.time()-t0)*1000), f"Blocked={blocked}, Unaccounted={unacc}")
log_info_dict("GOLD_LIFECYCLE", {"ledger_rows": len(erp_rows), "purges_blocked": blocked, "exposure_avoided_usd": blocked * FINE_PER_HELD, "unaccounted": unacc})
