# Presentation Deck Outline — DE-078 Pharma Retention Guard (7 Slides)

## Slide 1 — Title & Impact Headline
- **Pharma Data Retention & Lifecycle Guard (`DE-078`)**
- *"Zero accidental deletion of regulated pharma records. Zero silent data loss. AI-grounded incident triage in seconds."*
- Tejas Gokul Gunjal · Diggibyte AI Day Hackathon · Dec 19, 2026

## Slide 2 — The Business Problem (3-Persona Lens)
- **Business/Compliance:** Fragmented ERP, PV safety, and legal-hold documents risk FDA 21 CFR Part 11 violations from manual spreadsheets.
- **Data Architect:** Silent drops, schema drift, and duplicate replays break audit traceability.
- **Engineer:** No clear split between transient blips, source defects, and policy conflicts.

## Slide 3 — Solution Approach: Happy Path + High-Stakes Fault
- `BATCH_001` (Happy Path): Clean ingestion → AI-parsed policy rules → 100% reconciliation.
- `BATCH_002` (Injected Fault): Schema rename (`batch_lot_id`), new column (`cold_chain_breach_flag`), duplicate replay, malformed rows, late PV events, and **legacy purge colliding with active FDA/EMA Legal Hold**.
- Automated safeguard blocks unsafe deletions and routes to Human-in-the-Loop Safe Approval.

## Slide 4 — Lakehouse Architecture & AI in Every Step
- Insert Mermaid diagram from `docs/ARCHITECTURE.md`.
- Highlight tiered Databricks AI: `claude-haiku-5-5` (extraction/rationale), `bge-large-en` (schema drift + near-duplicate policy detection), `claude-sonnet-5-5` (incident briefs + copilot), **Delta hash cache** (`$0` retries, << `$40` cap).

## Slide 5 — Engineering & Data Science Proof
- **Zero Silent Data Loss:** Reconciliation invariant `unaccounted_rows = 0` across all batches/sources.
- **ML Model:** Isolation Forest + z-score ensemble benchmarked on labeled fault dataset (`Precision`, `Recall`, `F1` from `ml.model_evaluation_metrics`).
- **9/9 Automated Validation Checks PASS** (`docs/test_evidence.json`).

## Slide 6 — Live Product Experience (App + Dashboard + Genie)
- Screenshots of:
  1. Executive Overview & KPI cards + AI Budget Guard
  2. Exception Inspector with grounded AI Incident Brief & ALCOA+ Approval form
  3. Single-record Lineage Tracer (`Bronze → Silver → ML → Gold → Audit`)
  4. AI Audit Copilot answering compliance questions with cited IDs

## Slide 7 — Measurable Impact, Assumptions & Next Steps
- **Impact:** Regulated records saved, exposure avoided, triage hours saved, annual archive savings.
- **Honest Limitations:** Synthetic dataset (`SEED=78`), dry-run safe mode (no physical deletes), illustrative \$25K/record exposure figure.
- **Next Steps:** Connect live Auto Loader / Lakeflow Declarative Pipelines, Unity Catalog lineage tags, Slack/Teams webhook alerts via MCP, and RBAC dual-approver workflow.
