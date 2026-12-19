# Databricks notebook source
# MAGIC %md
# MAGIC ### Parameterized Gold Notebook: Policy & Legal Hold Coverage (`gold_policy_holds`)

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "PIPE-POL-003")
dbutils.widgets.text("gold_table", f"{CATALOG}.gold.policy_hold_coverage_gold")
dbutils.widgets.text("run_id", new_run_id("GLD_POL"))

pid = dbutils.widgets.get("pipeline_id")
gtbl = dbutils.widgets.get("gold_table")
run_id = dbutils.widgets.get("run_id")

t0 = time.time()
spark.sql(f"DELETE FROM {gtbl}")
spark.sql(f"""
INSERT INTO {gtbl}
SELECT d.doc_id, d._batch_id, d.doc_type, d.title, e.regulation, e.retention_years, e.hold_active,
       CASE WHEN LENGTH(TRIM(COALESCE(e.affected_lots_csv,'')))=0 THEN 0 ELSE SIZE(SPLIT(e.affected_lots_csv,',')) END,
       COALESCE(NULLIF(e.affected_lots_csv,''), 'ALL_DOMAINS_POLICY'),
       COALESCE((SELECT COUNT(DISTINCT l.record_id) FROM {CATALOG}.gold.record_lifecycle_ledger l WHERE e.hold_active=true AND ARRAY_CONTAINS(SPLIT(e.affected_lots_csv,','), l.lot_number)), 0),
       COALESCE((SELECT COUNT(DISTINCT pv.event_id) FROM {CATALOG}.silver.pv_events_clean pv WHERE e.hold_active=true AND ARRAY_CONTAINS(SPLIT(e.affected_lots_csv,','), pv.lot_number)), 0),
       COALESCE(NULLIF(e.similarity_to_existing_doc_id,''), 'NONE'),
       ROUND(COALESCE(e.similarity_score, 0.0), 3),
       CASE
         WHEN e.hold_active=true AND COALESCE(e.similarity_score,0)>=0.80 THEN 'HOLD_REAFFIRMATION_LINKED'
         WHEN e.hold_active=true THEN 'ACTIVE_HOLD_ENFORCED'
         ELSE 'ACTIVE_SOP_BASELINE'
       END,
       CASE
         WHEN e.hold_active=true AND COALESCE(e.similarity_score,0)>=0.80 THEN 'AI linked near-duplicate reaffirmation notice automatically.'
         WHEN e.hold_active=true THEN 'Indefinite preservation hold actively blocking purge jobs.'
         ELSE 'Corporate baseline retention policy.'
       END,
       current_timestamp()
FROM {CATALOG}.bronze.policy_docs_raw d
LEFT JOIN {CATALOG}.bronze.ai_document_extractions e ON d.doc_id=e.doc_id AND d._batch_id=e._batch_id
""")
cnt = int(q_scalar(f"SELECT COUNT(*) FROM {gtbl}") or 0)
log_run(run_id, pid, "GOLD", "GOLD_POLICY_HOLDS", "SUCCEEDED", cnt, cnt, 0, 0, int((time.time()-t0)*1000), f"Built {cnt} rows in {gtbl}")
dbutils.notebook.exit(json.dumps({"rows": cnt}))
