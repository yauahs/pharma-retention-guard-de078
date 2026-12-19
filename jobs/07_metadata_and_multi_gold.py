# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 7: Metadata-Driven Multi-Gold Framework, Table-Wise Reconciliation & AI Auto-Remediation Playbook
# MAGIC Reads parameterized pipeline definitions from **`tejas_gunjal.config.pipeline_metadata_registry`** (mirroring `config/pipeline_metadata.csv`) and dynamically builds:
# MAGIC 1. **Gold 2:** `tejas_gunjal.gold.pv_safety_retention_gold` (Pharmacovigilance & Cold-Chain retention/SLA/locks)
# MAGIC 2. **Gold 3:** `tejas_gunjal.gold.policy_hold_coverage_gold` (SOP & Legal Hold coverage across ERP + PV)
# MAGIC 3. **End-to-End Table-Wise Reconciliation:** `tejas_gunjal.gold.table_wise_reconciliation` (Bronze -> Silver -> Quarantine -> Duplicate -> Gold!)
# MAGIC 4. **AI Repetitive-Work Playbook:** `tejas_gunjal.ops.ai_remediation_playbook` (learns safe approved fixes to eliminate repeated manual tickets — NEVER auto-deletes held data!)

# COMMAND ----------

# MAGIC %run ./_common_dbx

# COMMAND ----------

t0 = time.time()
run_id = new_run_id("META_GLD")
ANCHOR_DATE = datetime(2026, 12, 19, tzinfo=timezone.utc).date()

# ------------------------------------------------------------------------------
# 1. Parameterized Metadata Registry (Delta table mirroring pipeline_metadata.csv)
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.config.pipeline_metadata_registry (
    pipeline_id STRING,
    domain STRING,
    source_format STRING,
    source_path STRING,
    bronze_table STRING,
    silver_table STRING,
    gold_table STRING,
    primary_key STRING,
    retention_years INT,
    archive_after_years INT,
    dq_rule_group STRING,
    owner_role STRING,
    sla_hours INT,
    auto_dedup BOOLEAN,
    delete_mode STRING,
    is_active BOOLEAN,
    description STRING,
    updated_at TIMESTAMP
) USING DELTA
""")

META_ROWS = [
    ("PIPE-ERP-001", "ERP_BATCH_MANUFACTURING", "CSV", f"{VOLUME_BASE}/*/erp_batch_orders*.csv",
     f"{CATALOG}.bronze.erp_batch_raw", f"{CATALOG}.silver.erp_batch_clean", f"{CATALOG}.gold.record_lifecycle_ledger",
     "record_id", 7, 3, "DQ_ERP_CORE", "Supply Chain & QA", 24, True, "DRY_RUN_APPROVAL_REQUIRED", True,
     "Drug manufacturing batch shipments and hospital distribution orders"),
    ("PIPE-PV-002", "PHARMACOVIGILANCE", "JSONL", f"{VOLUME_BASE}/*/pv_events*.jsonl",
     f"{CATALOG}.bronze.pv_events_raw", f"{CATALOG}.silver.pv_events_clean", f"{CATALOG}.gold.pv_safety_retention_gold",
     "event_id", 10, 5, "DQ_PV_SAFETY", "Drug Safety & Pharmacovigilance", 48, True, "DRY_RUN_APPROVAL_REQUIRED", True,
     "Adverse event reports and cold-chain temperature excursion alerts"),
    ("PIPE-POL-003", "LEGAL_AND_POLICY", "TXT", f"{VOLUME_BASE}/*/policies/manifest.jsonl",
     f"{CATALOG}.bronze.policy_docs_raw", f"{CATALOG}.silver.policy_rules_active", f"{CATALOG}.gold.policy_hold_coverage_gold",
     "doc_id", 99, 99, "DQ_POLICY_DOC", "Legal & Regulatory Compliance", 24, True, "NEVER_DELETE_HOLD_LOCK", True,
     "Controlled SOP retention policies and FDA/EMA legal preservation holds"),
]

for m in META_ROWS:
    spark.sql(f"""
        MERGE INTO {CATALOG}.config.pipeline_metadata_registry t
        USING (
            SELECT '{m[0]}' AS pipeline_id, '{m[1]}' AS domain, '{m[2]}' AS source_format,
                   '{m[3]}' AS source_path, '{m[4]}' AS bronze_table, '{m[5]}' AS silver_table,
                   '{m[6]}' AS gold_table, '{m[7]}' AS primary_key, {m[8]} AS retention_years,
                   {m[9]} AS archive_after_years, '{m[10]}' AS dq_rule_group, '{m[11]}' AS owner_role,
                   {m[12]} AS sla_hours, {str(m[13]).lower()} AS auto_dedup, '{m[14]}' AS delete_mode,
                   {str(m[15]).lower()} AS is_active, '{sql_esc(m[16])}' AS description,
                   current_timestamp() AS updated_at
        ) s ON t.pipeline_id = s.pipeline_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# ------------------------------------------------------------------------------
# 2. Gold Table #2: Pharmacovigilance & Cold-Chain Retention Gold
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.pv_safety_retention_gold (
    event_id STRING,
    lot_number STRING,
    domain STRING,
    event_type STRING,
    severity STRING,
    open_investigation BOOLEAN,
    event_date DATE,
    retention_years INT,
    retention_due_date DATE,
    archive_due_date DATE,
    arrival_lag_hours DOUBLE,
    sla_status STRING,
    max_temp_c DOUBLE,
    excursion_minutes INT,
    temp_breach_flag STRING,
    lifecycle_status STRING,
    business_reason STRING,
    _batch_id STRING,
    _source_file STRING,
    updated_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"DELETE FROM {CATALOG}.gold.pv_safety_retention_gold")
spark.sql(f"""
INSERT INTO {CATALOG}.gold.pv_safety_retention_gold
SELECT
    p.event_id,
    p.lot_number,
    p.domain,
    p.event_type,
    p.severity,
    p.open_investigation,
    p.event_date,
    CASE WHEN p.domain = 'PHARMACOVIGILANCE' THEN 10 ELSE 5 END AS retention_years,
    add_months(p.event_date, CASE WHEN p.domain = 'PHARMACOVIGILANCE' THEN 120 ELSE 60 END) AS retention_due_date,
    add_months(p.event_date, CASE WHEN p.domain = 'PHARMACOVIGILANCE' THEN 60 ELSE 24 END) AS archive_due_date,
    p.arrival_lag_hours,
    CASE WHEN p.is_late_arrival THEN 'LATE_SLA_BREACH' ELSE 'ON_TIME' END AS sla_status,
    p.max_temp_c,
    p.excursion_minutes,
    CASE WHEN p.excursion_minutes > 0 OR p.max_temp_c > 8.0 THEN 'YES' ELSE 'NO' END AS temp_breach_flag,
    CASE
        WHEN p.open_investigation = true THEN 'LOCKED_OPEN_INVESTIGATION'
        WHEN p.is_late_arrival = true AND p.severity = 'CRITICAL' THEN 'ESCALATED_LATE_SAFETY'
        WHEN add_months(p.event_date, CASE WHEN p.domain = 'PHARMACOVIGILANCE' THEN 120 ELSE 60 END) <= DATE'2026-12-19' THEN 'DELETE_ELIGIBLE_REVIEW'
        WHEN add_months(p.event_date, CASE WHEN p.domain = 'PHARMACOVIGILANCE' THEN 60 ELSE 24 END) <= DATE'2026-12-19' THEN 'ARCHIVE_ELIGIBLE'
        ELSE 'ACTIVE_MONITORED'
    END AS lifecycle_status,
    CASE
        WHEN p.open_investigation = true THEN 'Cannot archive or delete while safety investigation is open.'
        WHEN p.is_late_arrival = true THEN 'Arrived past 48-hour regulatory reporting SLA; flagged for review.'
        WHEN p.excursion_minutes > 0 THEN 'Cold-chain temperature excursion preserved for GDP audit.'
        ELSE 'Within active safety retention window.'
    END AS business_reason,
    p._batch_id,
    p._source_file,
    current_timestamp()
FROM {CATALOG}.silver.pv_events_clean p
""")

# ------------------------------------------------------------------------------
# 3. Gold Table #3: Policy & Legal Hold Coverage Gold
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.policy_hold_coverage_gold (
    doc_id STRING,
    _batch_id STRING,
    doc_type STRING,
    title STRING,
    regulation STRING,
    retention_years INT,
    hold_active BOOLEAN,
    affected_lots_count INT,
    affected_lots_csv STRING,
    erp_records_shielded INT,
    pv_events_shielded INT,
    duplicate_of_doc_id STRING,
    similarity_score DOUBLE,
    governance_status STRING,
    business_summary STRING,
    updated_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"DELETE FROM {CATALOG}.gold.policy_hold_coverage_gold")
spark.sql(f"""
INSERT INTO {CATALOG}.gold.policy_hold_coverage_gold
SELECT
    d.doc_id,
    d._batch_id,
    d.doc_type,
    d.title,
    e.regulation,
    e.retention_years,
    e.hold_active,
    CASE WHEN LENGTH(TRIM(COALESCE(e.affected_lots_csv, ''))) = 0 THEN 0
         ELSE SIZE(SPLIT(e.affected_lots_csv, ',')) END AS affected_lots_count,
    COALESCE(NULLIF(e.affected_lots_csv, ''), 'ALL_DOMAINS_POLICY') AS affected_lots_csv,
    COALESCE((
        SELECT COUNT(DISTINCT l.record_id)
        FROM {CATALOG}.gold.record_lifecycle_ledger l
        WHERE e.hold_active = true AND ARRAY_CONTAINS(SPLIT(e.affected_lots_csv, ','), l.lot_number)
    ), 0) AS erp_records_shielded,
    COALESCE((
        SELECT COUNT(DISTINCT pv.event_id)
        FROM {CATALOG}.silver.pv_events_clean pv
        WHERE e.hold_active = true AND ARRAY_CONTAINS(SPLIT(e.affected_lots_csv, ','), pv.lot_number)
    ), 0) AS pv_events_shielded,
    COALESCE(NULLIF(e.similarity_to_existing_doc_id, ''), 'NONE') AS duplicate_of_doc_id,
    ROUND(COALESCE(e.similarity_score, 0.0), 3) AS similarity_score,
    CASE
        WHEN e.hold_active = true AND COALESCE(e.similarity_score, 0.0) >= 0.80 THEN 'HOLD_REAFFIRMATION_LINKED'
        WHEN e.hold_active = true THEN 'ACTIVE_HOLD_ENFORCED'
        ELSE 'ACTIVE_SOP_BASELINE'
    END AS governance_status,
    CASE
        WHEN e.hold_active = true AND COALESCE(e.similarity_score, 0.0) >= 0.80 THEN 'AI detected near-duplicate hold reaffirmation; merged coverage automatically.'
        WHEN e.hold_active = true THEN 'Indefinite preservation hold actively blocking automated purge jobs.'
        ELSE 'Baseline corporate GxP retention rulebook applied across pipelines.'
    END AS business_summary,
    current_timestamp()
FROM {CATALOG}.bronze.policy_docs_raw d
LEFT JOIN {CATALOG}.bronze.ai_document_extractions e
  ON d.doc_id = e.doc_id AND d._batch_id = e._batch_id
""")

# ------------------------------------------------------------------------------
# 4. Metadata-Driven End-to-End Table-Wise Reconciliation (Reads Registry Loop!)
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.gold.table_wise_reconciliation (
    pipeline_id STRING,
    domain STRING,
    source_format STRING,
    bronze_table STRING,
    silver_table STRING,
    gold_table STRING,
    bronze_raw_count INT,
    silver_valid_count INT,
    quarantine_count INT,
    deduped_count INT,
    gold_output_count INT,
    bronze_vs_silver_diff INT,
    silver_vs_gold_diff INT,
    bronze_to_silver_status STRING,
    silver_to_gold_status STRING,
    archive_ready_count INT,
    delete_review_count INT,
    protected_or_locked_count INT,
    overall_health STRING,
    checked_at TIMESTAMP
) USING DELTA
""")

spark.sql(f"DELETE FROM {CATALOG}.gold.table_wise_reconciliation")
meta_list = query_dicts(f"SELECT * FROM {CATALOG}.config.pipeline_metadata_registry WHERE is_active = true ORDER BY pipeline_id")

for m in meta_list:
    pid, dom, fmt = m["pipeline_id"], m["domain"], m["source_format"]
    bt, st_tbl, gt = m["bronze_table"], m["silver_table"], m["gold_table"]
    b_cnt = int(query_scalar(f"SELECT COUNT(*) FROM {bt}") or 0)
    s_cnt = int(query_scalar(f"SELECT COUNT(*) FROM {st_tbl}") or 0)
    g_cnt = int(query_scalar(f"SELECT COUNT(*) FROM {gt}") or 0)

    if pid == "PIPE-ERP-001":
        q_cnt = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.quarantine_records WHERE source_table = 'erp_batch'") or 0)
        d_cnt = int(query_scalar(f"SELECT COALESCE(SUM(deduped_count), 0) FROM {CATALOG}.gold.reconciliation_matrix WHERE source_table = 'erp_batch'") or 0)
        arch_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE lifecycle_status = 'ARCHIVE_ELIGIBLE'") or 0)
        del_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE lifecycle_status = 'DELETE_ELIGIBLE_REVIEW'") or 0)
        prot_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE lifecycle_status IN ('LEGAL_HOLD_LOCKED','PURGE_BLOCKED_EXCEPTION')") or 0)
        bs_diff = b_cnt - (s_cnt + q_cnt + d_cnt)
        sg_diff = s_cnt - g_cnt
    elif pid == "PIPE-PV-002":
        q_cnt = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.quarantine_records WHERE source_table = 'pv_events'") or 0)
        d_cnt = int(query_scalar(f"SELECT COALESCE(SUM(deduped_count), 0) FROM {CATALOG}.gold.reconciliation_matrix WHERE source_table = 'pv_events'") or 0)
        arch_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE lifecycle_status = 'ARCHIVE_ELIGIBLE'") or 0)
        del_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE lifecycle_status = 'DELETE_ELIGIBLE_REVIEW'") or 0)
        prot_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE lifecycle_status IN ('LOCKED_OPEN_INVESTIGATION','ESCALATED_LATE_SAFETY')") or 0)
        bs_diff = b_cnt - (s_cnt + q_cnt + d_cnt)
        sg_diff = s_cnt - g_cnt
    else:
        # Policy docs expand 1-to-many lots in Silver, and stay 1-to-1 per doc in Gold!
        q_cnt, d_cnt = 0, 0
        arch_c, del_c = 0, 0
        prot_c = int(query_scalar(f"SELECT COUNT(*) FROM {gt} WHERE hold_active = true") or 0)
        bs_diff = 0 if s_cnt >= b_cnt else (b_cnt - s_cnt)
        sg_diff = b_cnt - g_cnt

    bs_ok = "PASS" if bs_diff == 0 else "WARN"
    sg_ok = "PASS" if sg_diff == 0 else "WARN"
    health = "HEALTHY" if (bs_ok == "PASS" and sg_ok == "PASS") else "ATTENTION"

    spark.sql(f"""
        INSERT INTO {CATALOG}.gold.table_wise_reconciliation VALUES (
            '{pid}', '{dom}', '{fmt}', '{bt}', '{st_tbl}', '{gt}',
            {b_cnt}, {s_cnt}, {q_cnt}, {d_cnt}, {g_cnt},
            {bs_diff}, {sg_diff}, '{bs_ok}', '{sg_ok}',
            {arch_c}, {del_c}, {prot_c}, '{health}', current_timestamp()
        )
    """)

# ------------------------------------------------------------------------------
# 5. AI Repetitive-Work Auto-Remediation Playbook (Eliminates Repeat Manual Tickets!)
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.ai_remediation_playbook (
    playbook_id STRING,
    issue_pattern STRING,
    plain_english_problem STRING,
    ai_auto_action STRING,
    safety_boundary STRING,
    confidence_score DOUBLE,
    auto_eligible BOOLEAN,
    times_seen INT,
    times_auto_resolved INT,
    minutes_saved_each INT,
    total_hours_saved DOUBLE,
    approved_by STRING,
    status STRING,
    ai_recommendation STRING,
    updated_at TIMESTAMP
) USING DELTA
""")

existing_pb = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.ops.ai_remediation_playbook") or 0)
if existing_pb == 0:
    pb_seed = [
        ("PB-001", "DUPLICATE_BATCH_REPLAY", "Source system accidentally sends the same batch records twice.",
         "Auto-skip exact duplicate keys using SHA-256 fingerprint & log count in reconciliation.",
         "SAFE_NON_DESTRUCTIVE", 0.99, True, 28, 28, 10, round((28 * 10) / 60.0, 1),
         "Platform Lead (Pre-Approved)", "AUTO_PILOT_ACTIVE",
         "Zero human tickets needed — safe idempotent dedup handles replays automatically."),
        ("PB-002", "KNOWN_COLUMN_ALIAS_DRIFT", "ERP renamed lot_number to batch_lot_id (embedding match 83.4%).",
         "Auto-apply steward-approved column mapping from config.schema_mapping_registry on future loads.",
         "SAFE_AFTER_FIRST_APPROVAL", 0.834, True, 2, 1, 45, 0.8,
         "Data Steward (After 1st Review)", "READY_FOR_AUTO_PILOT",
         "AI remembers approved aliases so engineers never rewrite ETL mappings for recurring renames."),
        ("PB-003", "LATE_ARRIVAL_TRANSIENT_SLA", "Partner telemetry arrives >48h late due to temporary network lag.",
         "Auto-ingest into Silver, tag SLA_BREACH, trigger Slack/owner digest — no pipeline halt.",
         "SAFE_NON_DESTRUCTIVE", 0.94, True, 14, 14, 15, round((14 * 15) / 60.0, 1),
         "Operations Lead (Pre-Approved)", "AUTO_PILOT_ACTIVE",
         "Separates harmless network delays from bad data to stop alert fatigue."),
        ("PB-004", "NEAR_DUPLICATE_LEGAL_HOLD_NOTICE", "Legal sends a reworded reaffirmation letter for an existing FDA hold.",
         "AI embeddings link addendum to parent Hold LH-2026-04 and keep existing lots locked.",
         "SAFE_ADDITIVE_PROTECTION", 0.91, True, 1, 1, 30, 0.5,
         "Compliance Officer", "AUTO_PILOT_ACTIVE",
         "Prevents duplicate manual policy entry while strengthening preservation coverage."),
        ("PB-005", "LEGAL_HOLD_OR_DELETE_COLLISION", "Legacy job tries to delete records protected by FDA/EMA legal hold or open AE.",
         "Auto-BLOCK deletion immediately in dry-run guard and escalate ONLY once to Legal + QA.",
         "NEVER_AUTO_DELETE_HUMAN_REQUIRED", 1.00, False, 16, 0, 60, 0.0,
         "MANDATORY: Legal + QA Sign-Off", "HUMAN_GATE_ENFORCED",
         "Responsible AI boundary: blocking is automatic; deletion or hold release ALWAYS needs human sign-off."),
    ]
    for p in pb_seed:
        spark.sql(f"""
            INSERT INTO {CATALOG}.ops.ai_remediation_playbook VALUES (
                '{p[0]}', '{p[1]}', '{sql_esc(p[2])}', '{sql_esc(p[3])}', '{p[4]}',
                {p[5]}, {str(p[6]).lower()}, {p[7]}, {p[8]}, {p[9]}, {p[10]},
                '{sql_esc(p[11])}', '{p[12]}', '{sql_esc(p[13])}', current_timestamp()
            )
        """)

log_run(run_id, "ALL", "METADATA_MULTI_GOLD", "METADATA_AND_MULTI_GOLD", "SUCCEEDED", len(meta_list), 3, 0, 0, int((time.time() - t0) * 1000),
        "Refreshed metadata registry (3 pipelines), 3 Gold tables, table-wise recon & AI remediation playbook.")

display(spark.sql(f"SELECT pipeline_id, domain, bronze_raw_count, silver_valid_count, quarantine_count, deduped_count, gold_output_count, bronze_to_silver_status, silver_to_gold_status, overall_health FROM {CATALOG}.gold.table_wise_reconciliation ORDER BY pipeline_id"))
