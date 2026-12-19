# Pharma Data Retention & Lifecycle Governance Platform (`DE-078`)

**Diggibyte AI Day Hackathon — Pharmaceuticals Edition 78**  
**Domain Mix:** Data Engineering (55%) · Data Science (15%) · Data Analytics & BI (15%) · Development (15%)

An end-to-end, **metadata-driven** Databricks lakehouse platform that automates pharmaceutical data retention, cold-archival, deletion review, legal-hold protection, anomaly scoring, AI auto-remediation, and ALCOA+ audit evidence — with **zero silent data loss** and **dry-run safe mode**.

---

## Live Databricks Assets
- **4-Task Metadata-Driven Serverless Workflow (`Job ID: 1017337052610584`):**  
  https://diggibyte.databricks.com/jobs/1017337052610584?o=7474644116043573
- **Live Executive Governance App (6 Tabs):**  
  https://pharma-retention-guard-tejas-7474644116043573.aws.databricksapps.com
- **Unity Catalog:** `tejas_gunjal` · **SQL Warehouse:** `tejas_gunjal` (`7adde808ba4f3d39`, Serverless PRO 2X-Small)

---

## Architecture: True Metadata-Driven Pipeline (4 Tasks, Zero Hardcoding)

Source files sit directly in the Unity Catalog Landing Volume (`/Volumes/tejas_gunjal/raw/landing/`). **No data is generated inside the pipeline.**  
Every source, target table, notebook path, retention rule, and SLA is configured in [`config/pipeline_metadata.csv`](config/pipeline_metadata.csv) and loaded into `tejas_gunjal.config.pipeline_metadata_registry`:

| Pipeline ID | Format | Landing Path | Bronze | Silver Notebook (`silver_notebook_path`) | Gold Notebook (`gold_notebook_path`) |
|---|---|---|---|---|---|
| `PIPE-ERP-001` | CSV | `/Volumes/tejas_gunjal/raw/landing/erp_batch/*.csv` | `bronze.erp_batch_raw` | `pipeline/silver_erp` → `silver.erp_batch_clean` | `pipeline/gold_erp_lifecycle` → `gold.record_lifecycle_ledger` |
| `PIPE-PV-002` | JSONL | `/Volumes/tejas_gunjal/raw/landing/pv_events/*.jsonl` | `bronze.pv_events_raw` | `pipeline/silver_pv` → `silver.pv_events_clean` | `pipeline/gold_pv_safety` → `gold.pv_safety_retention_gold` |
| `PIPE-POL-003` | TXT | `/Volumes/tejas_gunjal/raw/landing/policies/*.jsonl` | `bronze.policy_docs_raw` | `pipeline/silver_policy` → `silver.policy_rules_active` | `pipeline/gold_policy_holds` → `gold.policy_hold_coverage_gold` |

### 4-Task Workflow DAG
1. **`01_bronze_loader`** — **Single generic Bronze loader** looping `config.pipeline_metadata_registry` to ingest CSV, JSONL, and TXT manifests with SHA-256 payload fingerprints + cached `claude-haiku-5-5` policy/hold extraction.
2. **`02_silver_orchestrator`** — Loops `config.pipeline_metadata_registry` and dynamically executes each `silver_notebook_path` via `dbutils.notebook.run(...)` (schema drift via `bge-large-en` embeddings, DQ checks, quarantine routing, idempotent deduplication, 48h SLA lag detection).
3. **`03_gold_orchestrator`** — Loops `config.pipeline_metadata_registry` and dynamically executes each `gold_notebook_path` via `dbutils.notebook.run(...)` (applies retention, archive, delete-review, and legal-hold override rules across all 3 Gold tables).
4. **`04_recon_ml_and_audit`** — Loops `config.pipeline_metadata_registry` for table-wise Bronze → Silver → Gold reconciliation, batch ML anomaly scoring, grounded `claude-sonnet-5-5` incident briefs, AI Auto-Pilot Playbook (`ops.ai_remediation_playbook`), and 9 hard quality-gate assertions.

---

## Verified Dataset & Reconciliation (`0` Unaccounted Rows)
- **ERP (`10` raw):** `7` valid in Gold (`2` `ACTIVE`, `1` `ARCHIVE_ELIGIBLE`, `1` `DELETE_ELIGIBLE_REVIEW`, `1` `LEGAL_HOLD_LOCKED`, `2` `PURGE_BLOCKED_EXCEPTION`), `2` quarantined (`ERP-008` inverted dates, `ERP-009` negative qty), `1` duplicate skipped (`ERP-005` replay).
- **Safety & Cold Chain (`10` raw):** `7` valid in Gold (including `2` late SLA breaches & `3` open investigations), `2` quarantined (`PV-008` missing lot, `PV-009` `UNKNOWN_SEV`), `1` duplicate skipped (`PV-001` replay).
- **Policies & Legal Holds (`4` docs):** `SOP-RET-2026-V1`, `LH-2026-04` (FDA hold), `LH-2026-04-ADD` (AI-linked reaffirmation, `0.89` cosine similarity), `LH-2026-09` (EMA hold).

---

## Repository Structure
```text
pharma-retention-guard/
├── config/
│   ├── pipeline_metadata.csv         # Master metadata config (paths, tables, notebooks, retention, SLAs)
│   ├── project_config.json           # Catalog, AI models, pricing & $40 budget cap
│   ├── retention_policies_seed.json  # GxP retention rules (FDA 21 CFR, EU GMP, ICH GCP)
│   └── dq_rules_seed.json            # DQ rule registry (Schema, Completeness, Uniqueness, Freshness, Recon)
├── data/
│   ├── make_clean_landing.py         # Standalone script to create the 10-row landing files
│   └── landing_clean/                # Synthetic CSV, JSONL & policy files uploaded to UC Volume
├── metadata_pipeline/                # Databricks Serverless Workflow notebooks (11 notebooks)
│   ├── _helpers.py
│   ├── 01_bronze_loader.py           # Single generic Bronze loader
│   ├── 02_silver_orchestrator.py     # Dynamic Silver orchestrator (dbutils.notebook.run)
│   ├── silver_erp.py / silver_pv.py / silver_policy.py
│   ├── 03_gold_orchestrator.py       # Dynamic Gold orchestrator (dbutils.notebook.run)
│   ├── gold_erp_lifecycle.py / gold_pv_safety.py / gold_policy_holds.py
│   ├── 04_recon_ml_and_audit.py      # Table-wise recon, ML, AI briefs, playbook & 9 assertions
│   └── workflow_4tasks.json          # Databricks Job definition
├── app/
│   ├── app.py                        # 6-tab Executive Governance App (REST Bearer OAuth)
│   ├── app.yaml                      # Databricks Apps runtime config
│   └── requirements.txt
├── dashboard/
│   ├── bi_queries.sql                # Curated BI SQL queries
│   └── genie_instructions.md         # Databricks Genie Space setup
├── tests/
│   ├── verify_multi_gold.py          # Live table-wise recon & Gold verification
│   ├── test_app_queries_rest.py      # App SQL REST verification
│   └── test_pipeline_evidence.py     # Automated assertions
└── docs/
    ├── ARCHITECTURE.md
    ├── DEMO_SCRIPT.md
    └── PRESENTATION_OUTLINE.md
```

---

## Setup & Reproduction Steps
1. **Landing Data (one-time):** Run `python data/make_clean_landing.py` and upload `data/landing_clean/*` + `config/pipeline_metadata.csv` to `/Volumes/tejas_gunjal/raw/landing/`.
2. **Run Pipeline in Databricks (1 click):** Open **Jobs & Pipelines → `DE-078 Metadata-Driven Pharma Retention Pipeline`** (`1017337052610584`) and click **Run now**.
3. **Open Governance App:** Visit `https://pharma-retention-guard-tejas-7474644116043573.aws.databricksapps.com`:
   - **Executive Summary:** Plain-English totals & pipeline health.
   - **Dataset Explorer:** Table-wise Gold 1 / Gold 2 / Gold 3 drill-downs (`Quarantined`, `Archive Ready`, `Delete Review`, `Held / Blocked`, `Late SLA`, `Open Investigations`) with **CSV exports** and **Dry-Run Archive** button.
   - **Approvals & Automation:** Human-in-the-Loop approvals (updates `exception_queue`, `action_audit_evidence`, `record_lifecycle_ledger`, `schema_mapping_registry`) + AI Auto-Pilot Playbook (`Pattern Replay`).
   - **Audit Evidence:** Immutable ALCOA+ audit log, table-wise & batch reconciliation, quarantine/drift log, ML evaluation, and pipeline run logs.
   - **Record Lineage** & **Compliance Copilot:** Single-record trace and grounded Q&A (`claude-sonnet-5-5`).
4. **Verify via CLI (optional):**
   ```bash
   databricks auth login --host "https://diggibyte.databricks.com/?o=7474644116043573" --profile hackathon
   python tests/verify_multi_gold.py
   ```

---

## Dependencies & Explicit Assumptions
- **Databricks Runtime / App Dependencies:** Python 3.12, `streamlit>=1.38.0`, `pandas>=2.2.0`, `altair>=5.3.0`, Databricks Serverless Compute, SQL Warehouse (`tejas_gunjal`), Unity Catalog (`tejas_gunjal`).
- **Synthetic Data Only:** All records are synthetic (`BATCH_001` & `BATCH_002`); zero confidential, patient, or customer PII.
- **Dry-Run Safe Mode:** No physical deletion is executed automatically. Archiving and purge blocks update ledger state and record SHA-256 ALCOA+ audit rows.
- **Illustrative Business Figures:** Regulatory fine exposure is modeled at `$25,000`/protected record; storage savings at `$1.85`/record/year (65% cold-tier reduction).
- **AI Budget Guard:** Delta response caching (`bronze.ai_response_cache`) keeps re-runs near `$0`; soft stop at `$35` against the `$40` cap.
