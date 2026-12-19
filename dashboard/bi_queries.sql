-- ============================================================================
-- DE-078: Pharma Retention & Lifecycle Guard — AI/BI Dashboard SQL Queries
-- Catalog: tejas_gunjal | SQL Warehouse: tejas_gunjal (Serverless 2X-Small)
-- ============================================================================

-- 1. Executive KPI Scorecard
SELECT metric_key, metric_label, metric_value, metric_unit, category, narrative
FROM tejas_gunjal.gold.executive_impact_metrics
ORDER BY category, metric_key;

-- 2. Reconciliation Proof (Zero Silent Data Loss Invariant)
SELECT
  _batch_id,
  source_table,
  bronze_raw_count,
  silver_valid_count,
  quarantine_count,
  deduped_count,
  unaccounted_rows,
  reconciliation_status,
  ROUND(bronze_value_usd, 2) AS bronze_value_usd,
  ROUND(silver_value_usd, 2) AS silver_value_usd
FROM tejas_gunjal.gold.reconciliation_matrix
ORDER BY _batch_id, source_table;

-- 3. Record Lifecycle Distribution
SELECT
  lifecycle_status,
  risk_tier,
  SUM(record_count) AS record_count,
  ROUND(SUM(total_invoice_value_usd), 2) AS invoice_value_usd,
  ROUND(SUM(est_regulatory_exposure_usd), 2) AS regulatory_exposure_usd
FROM tejas_gunjal.gold.retention_compliance_summary
GROUP BY lifecycle_status, risk_tier
ORDER BY regulatory_exposure_usd DESC, record_count DESC;

-- 4. Regulatory Exposure by Domain & Framework
SELECT
  domain,
  regulation,
  SUM(record_count) AS total_records,
  SUM(CASE WHEN lifecycle_status IN ('PURGE_BLOCKED_EXCEPTION','LEGAL_HOLD_LOCKED') THEN record_count ELSE 0 END) AS protected_records,
  ROUND(SUM(est_regulatory_exposure_usd), 2) AS exposure_avoided_usd,
  ROUND(SUM(est_annual_storage_cost_usd), 2) AS annual_storage_cost_usd
FROM tejas_gunjal.gold.retention_compliance_summary
GROUP BY domain, regulation
ORDER BY exposure_avoided_usd DESC;

-- 5. ML Batch Anomaly Comparison (Happy Path vs Controlled Fault Injection)
SELECT
  _batch_id,
  isolation_forest_score,
  max_z_score,
  composite_risk_score,
  risk_tier,
  is_anomaly,
  top_drivers,
  ai_feature_rationale
FROM tejas_gunjal.ml.batch_anomaly_scores
ORDER BY _batch_id;

-- 6. ML Model Evaluation Metrics (Labeled Synthetic Benchmark)
SELECT
  model_name,
  eval_dataset,
  sample_size,
  true_positives,
  false_positives,
  true_negatives,
  false_negatives,
  precision_score,
  recall_score,
  f1_score,
  accuracy_score
FROM tejas_gunjal.ml.model_evaluation_metrics;

-- 7. Exception Queue & Exposure Breakdown
SELECT
  exception_id,
  _batch_id,
  exception_type,
  root_cause_category,
  severity,
  affected_record_count,
  risk_score,
  est_exposure_usd,
  approval_status,
  assigned_role,
  ai_incident_brief
FROM tejas_gunjal.gold.exception_queue
ORDER BY risk_score DESC;

-- 8. Quarantine Breakdown by DQ Dimension & Rule
SELECT
  _batch_id,
  source_table,
  dimension,
  failed_rule_id,
  severity,
  COUNT(*) AS quarantined_rows
FROM tejas_gunjal.silver.quarantine_records
GROUP BY _batch_id, source_table, dimension, failed_rule_id, severity
ORDER BY quarantined_rows DESC;

-- 9. AI Budget Utilization & Cache Savings
SELECT
  model_name,
  step_name,
  COUNT(*) AS total_calls,
  SUM(CASE WHEN cache_hit THEN 1 ELSE 0 END) AS cache_hits,
  SUM(prompt_tokens) AS total_prompt_tokens,
  SUM(completion_tokens) AS total_completion_tokens,
  ROUND(SUM(est_cost_usd), 5) AS est_cost_usd
FROM tejas_gunjal.ops.ai_usage_log
GROUP BY model_name, step_name
ORDER BY est_cost_usd DESC;

-- 10. Pipeline Execution Health & Audit Trail
SELECT
  run_id,
  batch_id,
  run_mode,
  stage,
  status,
  records_in,
  records_out,
  records_quarantined,
  records_deduped,
  duration_ms,
  logged_at
FROM tejas_gunjal.ops.pipeline_run_log
ORDER BY logged_at DESC;
