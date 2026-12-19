# Architecture Overview — Pharma Retention & Lifecycle Guard (`DE-078`)

```mermaid
flowchart LR
  subgraph CFG["Metadata Control Plane (CSV + Delta)"]
    META["config/pipeline_metadata.csv\nconfig.pipeline_metadata_registry"]
    RULES["config.retention_policy_rules\nconfig.dq_rule_registry\nconfig.schema_mapping_registry"]
    PB["ops.ai_remediation_playbook\n(AI Auto-Pilot Memory)"]
  end

  subgraph SRC["Multi-Format Synthetic Sources (UC Volume)"]
    CSV["ERP Batch Orders (CSV)"]
    JSONL["Safety & Cold-Chain (JSONL)"]
    TXT["SOP & FDA/EMA Holds (TXT)"]
  end

  subgraph BRZ["Bronze Layer (Immutable Evidence)"]
    B1["bronze.erp_batch_raw"]
    B2["bronze.pv_events_raw"]
    B3["bronze.policy_docs_raw\n+ claude-haiku-5-5 Extractor"]
  end

  subgraph SLV["Silver Layer (DQ + AI Drift + Quarantine)"]
    S1["silver.erp_batch_clean\n+ bge-large-en Schema Drift"]
    S2["silver.pv_events_clean\n+ 48h SLA Flag"]
    S3["silver.policy_rules_active\n+ Near-Dup Hold Link"]
    Q["silver.quarantine_records"]
  end

  subgraph ML["ML / DS Anomaly Engine"]
    ISO["Isolation Forest + Z-Score\n+ Record Purge Risk (0-100)"]
  end

  subgraph GLD["Gold Layer (3 Domain Gold + Governance)"]
    G1["Gold 1: record_lifecycle_ledger"]
    G2["Gold 2: pv_safety_retention_gold"]
    G3["Gold 3: policy_hold_coverage_gold"]
    REC["gold.table_wise_reconciliation\n+ exception_queue (Sonnet briefs)\n+ action_audit_evidence (ALCOA+)"]
  end

  subgraph APP["Business Consumption (Live Databricks App)"]
    UI["6-Tab App: Summary · Table-Wise\nMetadata/Recon (+ML Proof) · Auto-Pilot\nTrace a Record · AI Copilot"]
  end

  CSV --> B1 --> S1 --> G1
  JSONL --> B2 --> S2 --> G2
  TXT --> B3 --> S3 --> G3
  S1 --> Q
  S2 --> Q
  S2 --> G1
  S3 --> G1
  G1 --> G3
  S1 --> ISO --> G1
  META -.-> REC
  RULES -.-> S1
  G1 --> REC
  G2 --> REC
  G3 --> REC
  Q --> REC
  REC --> UI
  PB <--> UI
  UI -->|"Live Dry-Run Transitions"| G1
```

## 7-Task Databricks Serverless Workflow (`Job ID: 1017337052610584`)
`01_generate_and_setup` → `02_bronze_ingest` → `03_silver_transform` → `04_ml_risk_scoring` → `05_gold_lifecycle` → `07_metadata_and_multi_gold` → `06_validate_evidence`

## Key Design Decisions
1. **Reusable Metadata-Driven Pattern:** Onboarding a 4th pharma dataset means adding 1 row to `config/pipeline_metadata.csv` / `config.pipeline_metadata_registry` — not rewriting reconciliation or dashboard logic.
2. **Gold Dependency Transparency:** Gold 1 (`record_lifecycle_ledger`) and Gold 2 (`pv_safety_retention_gold`) are independent; Gold 3 (`policy_hold_coverage_gold`) depends on Gold 1 to compute `erp_records_shielded` per Hold ID.
3. **AI Auto-Pilot with Hard Safety Boundary:** Safe recurring patterns (`PB-001`..`PB-004`) auto-resolve without human tickets; destructive/legal-hold collisions (`PB-005`) always halt at Human-in-the-Loop Legal + QA approval.
4. **Live Dry-Run Transitions on Approval:** Approving `EXC-2026-001` transitions `PURGE_BLOCKED_EXCEPTION` → `LEGAL_HOLD_LOCKED_APPROVED`; approving `EXC-2026-002` approves `schema_mapping_registry` + `schema_drift_events` + promotes `PB-002` to `AUTO_PILOT_ACTIVE`; clicking Dry-Run Archive transitions `ARCHIVE_ELIGIBLE` → `ARCHIVED_COLD_DRY_RUN` — all stamped immutably with SHA-256 hashes in `gold.action_audit_evidence`.
5. **AI Budget Control:** Tiered routing (`haiku-5-5`, `bge-large-en`, `sonnet-5-5`) + Delta hash cache (`$0` on retries) + `$35` soft stop (`$40` cap).
