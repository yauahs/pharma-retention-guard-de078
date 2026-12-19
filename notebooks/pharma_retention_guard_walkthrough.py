# Databricks notebook source
# MAGIC %md
# MAGIC # 🛡️ DE-078: Pharma Data Retention & Lifecycle Guard
# MAGIC **End-to-End Lakehouse Prototype | Catalog:** `tejas_gunjal` | **SQL Warehouse:** `tejas_gunjal` (Serverless 2X-Small)
# MAGIC
# MAGIC This notebook lets reviewers and judges inspect every layer interactively:
# MAGIC 1. **Bronze** — Immutable raw multi-format evidence (CSV + JSONL + SOP/Legal Hold TXT) + AI extraction
# MAGIC 2. **Silver** — Metadata-driven DQ, AI embedding schema-drift mapping, Quarantine, & Idempotent dedup
# MAGIC 3. **ML / Data Science** — Isolation Forest + z-score anomaly detection, evaluation metrics (P/R/F1), record purge risk score
# MAGIC 4. **Gold** — Record Lifecycle Ledger, Zero-Silent-Data-Loss Reconciliation, Impact KPIs, & AI Incident Briefs
# MAGIC 5. **Audit & Governance** — Immutable ALCOA+ approval trail & live AI budget telemetry (`< $40` cap)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Executive Impact Scorecard
# MAGIC SELECT metric_label, metric_value, metric_unit, category, narrative
# MAGIC FROM tejas_gunjal.gold.executive_impact_metrics
# MAGIC ORDER BY category, metric_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2. Bronze Raw Evidence Counts (Zero Filtering, Full Replayability)
# MAGIC SELECT 'bronze.erp_batch_raw' AS table_name, _batch_id, COUNT(*) AS row_count
# MAGIC FROM tejas_gunjal.bronze.erp_batch_raw GROUP BY _batch_id
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.pv_events_raw', _batch_id, COUNT(*)
# MAGIC FROM tejas_gunjal.bronze.pv_events_raw GROUP BY _batch_id
# MAGIC UNION ALL
# MAGIC SELECT 'bronze.policy_docs_raw', _batch_id, COUNT(*)
# MAGIC FROM tejas_gunjal.bronze.policy_docs_raw GROUP BY _batch_id
# MAGIC ORDER BY table_name, _batch_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. AI-Parsed Policy & Legal Hold Notices (+ Semantic Similarity)
# MAGIC SELECT doc_id, _batch_id, doc_type, ai_classification, hold_active, retention_years,
# MAGIC        affected_lots_csv, similarity_to_existing_doc_id, similarity_score, model_used
# MAGIC FROM tejas_gunjal.bronze.ai_document_extractions
# MAGIC ORDER BY _batch_id, doc_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4. AI Embedding Schema Drift Detection (Evolving Source Condition)
# MAGIC SELECT _batch_id, drift_type, incoming_column, suggested_canonical_column,
# MAGIC        embedding_similarity, resolution_status, ai_explanation
# MAGIC FROM tejas_gunjal.silver.schema_drift_events
# MAGIC ORDER BY _batch_id, incoming_column;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 5. Zero-Silent-Data-Loss Reconciliation Proof (unaccounted_rows MUST = 0)
# MAGIC SELECT _batch_id, source_table, bronze_raw_count, silver_valid_count,
# MAGIC        quarantine_count, deduped_count, unaccounted_rows, reconciliation_status
# MAGIC FROM tejas_gunjal.gold.reconciliation_matrix
# MAGIC ORDER BY _batch_id, source_table;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 6. Quarantined Malformed Records (Preserved with Exact Rule Violated)
# MAGIC SELECT quarantine_id, _batch_id, source_table, record_key, failed_rule_id,
# MAGIC        dimension, severity, failure_reason, suggested_fix
# MAGIC FROM tejas_gunjal.silver.quarantine_records
# MAGIC ORDER BY _batch_id, source_table, failed_rule_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 7. ML Batch Anomaly Comparison (Happy Path vs Fault Injection) + AI Rationale
# MAGIC SELECT _batch_id, isolation_forest_score, max_z_score, composite_risk_score,
# MAGIC        risk_tier, is_anomaly, top_drivers, ai_feature_rationale
# MAGIC FROM tejas_gunjal.ml.batch_anomaly_scores
# MAGIC ORDER BY _batch_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 8. ML Evaluation Metrics on Labeled Benchmark
# MAGIC SELECT model_name, sample_size, true_positives, false_positives,
# MAGIC        true_negatives, false_negatives, precision_score, recall_score, f1_score, accuracy_score
# MAGIC FROM tejas_gunjal.ml.model_evaluation_metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 9. Prioritized Exceptions with Grounded AI Incident Briefs (claude-sonnet-5-5)
# MAGIC SELECT exception_id, _batch_id, exception_type, root_cause_category, severity,
# MAGIC        affected_record_count, risk_score, est_exposure_usd, approval_status,
# MAGIC        ai_incident_brief, recommended_action
# MAGIC FROM tejas_gunjal.gold.exception_queue
# MAGIC ORDER BY risk_score DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 10. Single-Record Lineage Trace Example (Blocked FDA Hold Purge Record)
# MAGIC SELECT g.record_id, g.lot_number, g.domain, g.lifecycle_status, g.purge_risk_score,
# MAGIC        g.legal_hold_id, g.open_adverse_event, g.decision_reason,
# MAGIC        m.reason_codes, g._batch_id, g._source_file, g._payload_hash
# MAGIC FROM tejas_gunjal.gold.record_lifecycle_ledger g
# MAGIC LEFT JOIN tejas_gunjal.ml.record_purge_risk_scores m ON g.record_id = m.record_id
# MAGIC WHERE g.lifecycle_status = 'PURGE_BLOCKED_EXCEPTION'
# MAGIC ORDER BY g.purge_risk_score DESC
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 11. Immutable ALCOA+ Approval & Action Audit Trail
# MAGIC SELECT * FROM tejas_gunjal.gold.action_audit_evidence ORDER BY action_ts DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 12. Live AI Budget Telemetry (Target: << $40.00 cap)
# MAGIC SELECT model_name, step_name, COUNT(*) AS calls,
# MAGIC        SUM(CASE WHEN cache_hit THEN 1 ELSE 0 END) AS cache_hits,
# MAGIC        ROUND(SUM(est_cost_usd), 5) AS est_cost_usd
# MAGIC FROM tejas_gunjal.ops.ai_usage_log
# MAGIC GROUP BY model_name, step_name
# MAGIC ORDER BY est_cost_usd DESC;
