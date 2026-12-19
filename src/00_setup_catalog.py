"""Step 0: Initialize Unity Catalog schemas, managed volume, Delta tables, and metadata configs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, List

from src.utils.common import log_structured, new_run_id, sql_escape
from src.utils.dbx_sql import CATALOG, DatabricksSQLClient


def setup_catalog(client: DatabricksSQLClient | None = None, run_id: str | None = None) -> None:
    db = client or DatabricksSQLClient()
    rid = run_id or new_run_id("SETUP")
    cat = db.catalog
    root_dir = Path(__file__).resolve().parent.parent

    log_structured("SETUP", "STARTED", f"Initializing schemas and tables in {cat}", run_id=rid)

    # 1) Schemas & Managed Landing Volume
    for schema in ["config", "raw", "bronze", "silver", "ml", "gold", "ops"]:
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {cat}.{schema}")
    db.execute(f"CREATE VOLUME IF NOT EXISTS {cat}.raw.landing")

    # 2) Config tables (metadata-driven rules)
    ddl_statements: List[str] = [
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.config.retention_policy_rules (
            rule_id STRING,
            domain STRING,
            regulation STRING,
            retention_years INT,
            anchor_date_field STRING,
            archive_after_years INT,
            delete_requires_approval BOOLEAN,
            legal_hold_overrides_delete BOOLEAN,
            source_doc_id STRING,
            ai_extracted BOOLEAN,
            description STRING,
            updated_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.config.dq_rule_registry (
            rule_id STRING,
            table_name STRING,
            dimension STRING,
            severity STRING,
            check_expression STRING,
            action STRING,
            description STRING,
            is_active BOOLEAN
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.config.schema_mapping_registry (
            mapping_id STRING,
            source_table STRING,
            incoming_column STRING,
            canonical_column STRING,
            mapping_type STRING,
            similarity_score DOUBLE,
            approval_status STRING,
            proposed_by STRING,
            updated_at TIMESTAMP
        ) USING DELTA
        """,
        # 3) Bronze tables (immutable raw evidence + cache)
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.bronze.erp_batch_raw (
            _batch_id STRING,
            _source_file STRING,
            _source_format STRING,
            _run_mode STRING,
            _ingest_ts TIMESTAMP,
            _payload_hash STRING,
            _raw_payload STRING,
            _schema_columns STRING
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.bronze.pv_events_raw (
            _batch_id STRING,
            _source_file STRING,
            _source_format STRING,
            _run_mode STRING,
            _ingest_ts TIMESTAMP,
            _payload_hash STRING,
            _raw_payload STRING
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.bronze.policy_docs_raw (
            _batch_id STRING,
            doc_id STRING,
            doc_type STRING,
            title STRING,
            effective_date STRING,
            content STRING,
            _source_file STRING,
            _ingest_ts TIMESTAMP,
            _payload_hash STRING
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.bronze.ai_response_cache (
            cache_key STRING,
            model_name STRING,
            step_name STRING,
            response_text STRING,
            created_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.bronze.ai_document_extractions (
            doc_id STRING,
            _batch_id STRING,
            doc_type STRING,
            extracted_json STRING,
            ai_classification STRING,
            affected_lots_csv STRING,
            retention_years INT,
            hold_active BOOLEAN,
            regulation STRING,
            similarity_to_existing_doc_id STRING,
            similarity_score DOUBLE,
            model_used STRING,
            extracted_at TIMESTAMP
        ) USING DELTA
        """,
        # 4) Silver tables (validated, evolved, quarantined)
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.silver.erp_batch_clean (
            record_id STRING,
            lot_number STRING,
            ndc_code STRING,
            product_name STRING,
            domain STRING,
            customer_id STRING,
            customer_name STRING,
            manufacture_date DATE,
            expiry_date DATE,
            shipment_date DATE,
            quantity_units INT,
            invoice_amount_usd DOUBLE,
            contract_status STRING,
            qa_signature_present BOOLEAN,
            source_purge_request BOOLEAN,
            cold_chain_breach_flag STRING,
            notes STRING,
            ai_note_category STRING,
            event_ts TIMESTAMP,
            _batch_id STRING,
            _source_file STRING,
            _payload_hash STRING,
            _ingest_ts TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.silver.pv_events_clean (
            event_id STRING,
            lot_number STRING,
            domain STRING,
            event_type STRING,
            severity STRING,
            open_investigation BOOLEAN,
            event_date DATE,
            event_ts TIMESTAMP,
            min_temp_c DOUBLE,
            max_temp_c DOUBLE,
            excursion_minutes INT,
            reporter STRING,
            narrative STRING,
            ingested_at TIMESTAMP,
            arrival_lag_hours DOUBLE,
            is_late_arrival BOOLEAN,
            _batch_id STRING,
            _source_file STRING,
            _payload_hash STRING
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.silver.policy_rules_active (
            policy_id STRING,
            doc_type STRING,
            regulation STRING,
            retention_years INT,
            hold_active BOOLEAN,
            affected_lot_number STRING,
            summary STRING,
            source_doc_id STRING,
            validated_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.silver.quarantine_records (
            quarantine_id STRING,
            _batch_id STRING,
            source_table STRING,
            record_key STRING,
            failed_rule_id STRING,
            dimension STRING,
            severity STRING,
            failure_reason STRING,
            suggested_fix STRING,
            raw_payload STRING,
            quarantined_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.silver.schema_drift_events (
            drift_id STRING,
            _batch_id STRING,
            source_table STRING,
            drift_type STRING,
            incoming_column STRING,
            suggested_canonical_column STRING,
            embedding_similarity DOUBLE,
            ai_explanation STRING,
            resolution_status STRING,
            detected_at TIMESTAMP
        ) USING DELTA
        """,
        # 5) ML tables
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.ml.batch_anomaly_features (
            _batch_id STRING,
            total_rows INT,
            duplicate_rate DOUBLE,
            null_or_malformed_rate DOUBLE,
            late_arrival_rate DOUBLE,
            avg_lag_hours DOUBLE,
            purge_request_rate DOUBLE,
            hold_conflict_count INT,
            schema_drift_count INT,
            missing_qa_sig_rate DOUBLE,
            computed_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.ml.batch_anomaly_scores (
            _batch_id STRING,
            isolation_forest_score DOUBLE,
            max_z_score DOUBLE,
            composite_risk_score DOUBLE,
            risk_tier STRING,
            is_anomaly BOOLEAN,
            top_drivers STRING,
            ai_feature_rationale STRING,
            model_version STRING,
            scored_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.ml.record_purge_risk_scores (
            record_id STRING,
            lot_number STRING,
            _batch_id STRING,
            purge_risk_score DOUBLE,
            risk_tier STRING,
            legal_hold_match BOOLEAN,
            open_critical_ae BOOLEAN,
            missing_qa_sig BOOLEAN,
            retention_days_remaining INT,
            reason_codes STRING,
            scored_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.ml.model_evaluation_metrics (
            model_name STRING,
            eval_dataset STRING,
            sample_size INT,
            true_positives INT,
            false_positives INT,
            true_negatives INT,
            false_negatives INT,
            precision_score DOUBLE,
            recall_score DOUBLE,
            f1_score DOUBLE,
            accuracy_score DOUBLE,
            evaluated_at TIMESTAMP
        ) USING DELTA
        """,
        # 6) Gold tables (curated lifecycle ledger, reconciliation, exceptions, audit)
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.gold.record_lifecycle_ledger (
            record_id STRING,
            lot_number STRING,
            ndc_code STRING,
            product_name STRING,
            domain STRING,
            regulation STRING,
            customer_name STRING,
            manufacture_date DATE,
            expiry_date DATE,
            retention_years INT,
            retention_due_date DATE,
            archive_due_date DATE,
            days_until_retention_end INT,
            invoice_amount_usd DOUBLE,
            legal_hold_active BOOLEAN,
            legal_hold_id STRING,
            open_adverse_event BOOLEAN,
            source_purge_request BOOLEAN,
            cold_chain_breach_flag STRING,
            purge_risk_score DOUBLE,
            risk_tier STRING,
            lifecycle_status STRING,
            decision_reason STRING,
            _batch_id STRING,
            _source_file STRING,
            _payload_hash STRING,
            updated_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.gold.reconciliation_matrix (
            recon_id STRING,
            _batch_id STRING,
            source_table STRING,
            bronze_raw_count INT,
            silver_valid_count INT,
            quarantine_count INT,
            deduped_count INT,
            unaccounted_rows INT,
            reconciliation_status STRING,
            bronze_value_usd DOUBLE,
            silver_value_usd DOUBLE,
            checked_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.gold.retention_compliance_summary (
            domain STRING,
            regulation STRING,
            lifecycle_status STRING,
            risk_tier STRING,
            record_count INT,
            total_invoice_value_usd DOUBLE,
            est_regulatory_exposure_usd DOUBLE,
            est_annual_storage_cost_usd DOUBLE,
            refreshed_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.gold.exception_queue (
            exception_id STRING,
            _batch_id STRING,
            exception_type STRING,
            root_cause_category STRING,
            severity STRING,
            affected_table STRING,
            affected_record_count INT,
            sample_record_ids STRING,
            risk_score DOUBLE,
            est_exposure_usd DOUBLE,
            ai_incident_brief STRING,
            recommended_action STRING,
            rollback_plan STRING,
            approval_status STRING,
            assigned_role STRING,
            created_at TIMESTAMP,
            updated_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.gold.action_audit_evidence (
            audit_id STRING,
            exception_id STRING,
            actor_name STRING,
            actor_role STRING,
            action_taken STRING,
            dry_run_mode BOOLEAN,
            before_state STRING,
            after_state STRING,
            affected_count INT,
            justification STRING,
            evidence_hash STRING,
            action_ts TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.gold.executive_impact_metrics (
            metric_key STRING,
            metric_label STRING,
            metric_value DOUBLE,
            metric_unit STRING,
            category STRING,
            narrative STRING,
            computed_at TIMESTAMP
        ) USING DELTA
        """,
        # 7) Ops & observability tables
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.ops.pipeline_run_log (
            run_id STRING,
            batch_id STRING,
            run_mode STRING,
            stage STRING,
            status STRING,
            records_in INT,
            records_out INT,
            records_quarantined INT,
            records_deduped INT,
            duration_ms INT,
            message STRING,
            logged_at TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {cat}.ops.ai_usage_log (
            run_id STRING,
            step_name STRING,
            model_name STRING,
            cache_key STRING,
            prompt_tokens INT,
            completion_tokens INT,
            est_cost_usd DOUBLE,
            cache_hit BOOLEAN,
            logged_at TIMESTAMP
        ) USING DELTA
        """,
    ]

    for stmt in ddl_statements:
        db.execute(stmt)

    # 8) Seed metadata-driven config tables (idempotent MERGE)
    policies: List[Dict] = json.loads(
        (root_dir / "config" / "retention_policies_seed.json").read_text(encoding="utf-8")
    )
    for p in policies:
        db.execute(
            f"""
            MERGE INTO {cat}.config.retention_policy_rules t
            USING (
                SELECT '{p['rule_id']}' AS rule_id,
                       '{p['domain']}' AS domain,
                       '{sql_escape(p['regulation'])}' AS regulation,
                       {int(p['retention_years'])} AS retention_years,
                       '{p['anchor_date_field']}' AS anchor_date_field,
                       {int(p['archive_after_years'])} AS archive_after_years,
                       {str(p['delete_requires_approval']).lower()} AS delete_requires_approval,
                       {str(p['legal_hold_overrides_delete']).lower()} AS legal_hold_overrides_delete,
                       'SOP-RET-2026-V1' AS source_doc_id,
                       false AS ai_extracted,
                       '{sql_escape(p['description'])}' AS description,
                       current_timestamp() AS updated_at
            ) s
            ON t.rule_id = s.rule_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    dq_rules: List[Dict] = json.loads(
        (root_dir / "config" / "dq_rules_seed.json").read_text(encoding="utf-8")
    )
    for r in dq_rules:
        db.execute(
            f"""
            MERGE INTO {cat}.config.dq_rule_registry t
            USING (
                SELECT '{r['rule_id']}' AS rule_id,
                       '{r['table_name']}' AS table_name,
                       '{r['dimension']}' AS dimension,
                       '{r['severity']}' AS severity,
                       '{sql_escape(r['check_expression'])}' AS check_expression,
                       '{r['action']}' AS action,
                       '{sql_escape(r['description'])}' AS description,
                       true AS is_active
            ) s
            ON t.rule_id = s.rule_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    # Seed baseline canonical schema mappings
    canonical_cols = [
        "record_id", "lot_number", "ndc_code", "product_name", "domain",
        "customer_id", "customer_name", "manufacture_date", "expiry_date",
        "shipment_date", "quantity_units", "invoice_amount_usd", "contract_status",
        "qa_signature_present", "source_purge_request", "notes", "event_ts",
    ]
    for col in canonical_cols:
        db.execute(
            f"""
            MERGE INTO {cat}.config.schema_mapping_registry t
            USING (
                SELECT 'MAP-CANON-{col.upper()}' AS mapping_id,
                       'erp_batch' AS source_table,
                       '{col}' AS incoming_column,
                       '{col}' AS canonical_column,
                       'CANONICAL' AS mapping_type,
                       1.0 AS similarity_score,
                       'APPROVED' AS approval_status,
                       'SYSTEM_SEED' AS proposed_by,
                       current_timestamp() AS updated_at
            ) s
            ON t.mapping_id = s.mapping_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    log_structured("SETUP", "SUCCEEDED", f"All schemas, volume, tables, and metadata seeds ready in {cat}.", run_id=rid)


if __name__ == "__main__":
    setup_catalog()
