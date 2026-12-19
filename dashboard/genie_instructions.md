# Databricks Genie Space Configuration — Pharma Retention Guard (DE-078)

## Recommended Title
**Pharma Retention & Lifecycle Compliance Genie**

## Tables to Include
- `tejas_gunjal.gold.record_lifecycle_ledger`
- `tejas_gunjal.gold.reconciliation_matrix`
- `tejas_gunjal.gold.retention_compliance_summary`
- `tejas_gunjal.gold.exception_queue`
- `tejas_gunjal.gold.action_audit_evidence`
- `tejas_gunjal.gold.executive_impact_metrics`
- `tejas_gunjal.ml.batch_anomaly_scores`
- `tejas_gunjal.ml.model_evaluation_metrics`
- `tejas_gunjal.silver.schema_drift_events`
- `tejas_gunjal.silver.quarantine_records`

## General Instructions to Paste into Genie
> This space tracks pharmaceutical data retention, archival, legal hold protection, data quality reconciliation, and ML anomaly detection for catalog `tejas_gunjal`.
> - A record with `lifecycle_status = 'PURGE_BLOCKED_EXCEPTION'` was protected from an unsafe upstream automated deletion request because it is under an active FDA/EMA legal hold, has an open critical/high adverse event, or has remaining mandatory retention days.
> - Zero silent data loss is verified when `unaccounted_rows = 0` in `reconciliation_matrix` (`bronze_raw_count = silver_valid_count + quarantine_count + deduped_count`).
> - Financial exposure for blocked held records uses `$25,000` per record (synthetic assumption for demonstration).
> - Always cite exact `batch_id`, `exception_id`, `lot_number`, or `record_id` values when summarizing incidents.

## Sample Questions for Live Demo
1. *Which batch lots are currently blocked from deletion due to legal holds or open adverse events?*
2. *Compare BATCH_001 and BATCH_002 on ML anomaly score, quarantine count, and duplicate replay count.*
3. *Prove whether there is any silent data loss across Bronze, Silver, and Quarantine.*
4. *What is our total regulatory exposure avoided by domain and regulation?*
5. *Show the Precision, Recall, and F1 score of the anomaly detection model.*
6. *List all pending compliance exceptions ordered by dollar exposure.*
