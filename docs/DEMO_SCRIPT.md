# 3-Minute Demo Script — DE-078 Pharma Retention & Lifecycle Guard

- **[0:00–0:25] Hook & Problem:**  
  *"Deleting the wrong batch record in pharma is an FDA disaster — keeping everything forever wastes millions. Teams still rely on manual checks across ERP, safety alerts, and legal-hold PDFs. We built **Pharma Data Retention & Lifecycle Guard** on Databricks."*

- **[0:25–0:55] 7-Task Serverless Workflow DAG:**  
  Open **Jobs & Pipelines → `DE-078 Pharma Retention & Lifecycle Guard` (`1017337052610584`)**. Point at the green DAG:  
  *"One click runs 3 real sources (CSV, JSONL, TXT) through Bronze evidence, Silver DQ + AI schema drift, Isolation Forest ML scoring, 3 domain Gold tables, metadata-driven reconciliation, and 9 hard quality gates — all hash-cached well under \$40."*

- **[0:55–1:30] Tab 1 — Business Summary & Tab 2 — Table-Wise Dashboards:**  
  Open the live App. Point out zero jargon on Tab 1 (`Data Silently Lost = 0`, blocked deletions, exposure avoided, AI auto-resolved hours). Switch to **Tab 2** and click through **Gold 1 (ERP)** → **Gold 2 (Patient Safety)** → **Gold 3 (SOPs & Legal Holds)** (*"each Gold table gets its own clean dashboard and Bronze→Silver→Gold recon"*). Optionally click **Approve Dry-Run Archive** on Gold 1 to show live state transition!

- **[1:30–2:00] Tab 3 — Metadata Registry & ML Proof:**  
  Show `config.pipeline_metadata_registry` (*"add 1 row to onboard a 4th table"*), side-by-side recon chart, and expand **Technical, ML & Quarantine Proof** to flash `BATCH_001` vs `BATCH_002` anomaly separation, benchmark P/R/F1, `batch_lot_id → lot_number` embedding similarity, and quarantined rows.

- **[2:00–2:35] Tab 4 — AI Auto-Pilot Playbook & Safe Approvals:**  
  Click **⚡ Simulate Next Repeat Event** on `PB-001` (duplicate replay → **auto-resolved, 0 tickets!**), then on `PB-005` (legal hold collision → **BLOCKED, human gate enforced!**). Submit a dry-run decision on an exception to show **live Gold/Config state transition + immutable SHA-256 audit row**.

- **[2:35–3:00] Tab 5 — Trace a Record & Tab 6 — AI Copilot:**  
  Trace a blocked record top-to-bottom (`Raw File → Quality → Legal Hold → Final Decision`), then ask the Copilot *"Which legal holds protect the most records?"* Close with **`12/12` automated tests passing** and **`~$0.014` AI spend out of `$40`**.
