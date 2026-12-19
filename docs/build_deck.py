"""Generate an infographic-style 16:9 PowerPoint presentation for DE-078."""

from __future__ import annotations

from pathlib import Path
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt

NAVY = RGBColor(11, 37, 69)       # #0B2545
TEAL = RGBColor(15, 118, 110)     # #0F766E
TEAL_LIGHT = RGBColor(240, 253, 250)
BG = RGBColor(246, 248, 251)      # #F6F8FB
WHITE = RGBColor(255, 255, 255)
SLATE = RGBColor(71, 85, 105)     # #475569
BORDER = RGBColor(203, 213, 225)  # #CBD5E1
RED = RGBColor(185, 28, 28)       # #B91C1C
RED_BG = RGBColor(254, 242, 242)
AMBER = RGBColor(180, 83, 9)      # #B45309
AMBER_BG = RGBColor(255, 251, 235)
BLUE = RGBColor(3, 105, 161)      # #0369A1
GREEN = RGBColor(6, 95, 70)       # #065F46
GREEN_BG = RGBColor(236, 253, 245)


def set_bg(slide, color=BG):
    bg = slide.background
    fill = bg.fill
    fill.solid()
    fill.fore_color.rgb = color


def add_header(slide, tag: str, title: str, subtitle: str = ""):
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(1.15))
    bar.fill.solid()
    bar.fill.fore_color.rgb = NAVY
    bar.line.fill.background()

    accent = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(1.15), Inches(13.333), Inches(0.06))
    accent.fill.solid()
    accent.fill.fore_color.rgb = TEAL
    accent.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.55), Inches(0.12), Inches(12.2), Inches(0.95))
    tf = tb.text_frame
    tf.word_wrap = True
    p0 = tf.paragraphs[0]
    p0.text = tag.upper()
    p0.font.size = Pt(10)
    p0.font.bold = True
    p0.font.color.rgb = RGBColor(94, 234, 212)

    p1 = tf.add_paragraph()
    p1.text = title
    p1.font.size = Pt(24)
    p1.font.bold = True
    p1.font.color.rgb = WHITE

    if subtitle:
        st = slide.shapes.add_textbox(Inches(0.55), Inches(1.28), Inches(12.2), Inches(0.4))
        stf = st.text_frame
        stf.word_wrap = True
        sp = stf.paragraphs[0]
        sp.text = subtitle
        sp.font.size = Pt(13)
        sp.font.color.rgb = SLATE


def add_footer(slide, num: int, total: int = 9):
    tb = slide.shapes.add_textbox(Inches(0.55), Inches(7.15), Inches(12.2), Inches(0.28))
    tf = tb.text_frame
    p = tf.paragraphs[0]
    p.text = f"DE-078 · Pharma Data Retention & Lifecycle Governance Platform  |  Diggibyte AI Day 2026  |  Slide {num} / {total}"
    p.font.size = Pt(9.5)
    p.font.color.rgb = SLATE
    p.alignment = PP_ALIGN.RIGHT


def add_card(slide, left, top, width, height, title: str, body: str, top_color=TEAL, bg_color=WHITE, title_size=14, body_size=11.5):
    card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    card.adjustments[0] = 0.03
    card.fill.solid()
    card.fill.fore_color.rgb = bg_color
    card.line.color.rgb = BORDER
    card.line.width = Pt(1)

    strip = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(0.08))
    strip.fill.solid()
    strip.fill.fore_color.rgb = top_color
    strip.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(left + 0.18), Inches(top + 0.16), Inches(width - 0.36), Inches(height - 0.26))
    tf = tb.text_frame
    tf.word_wrap = True
    p0 = tf.paragraphs[0]
    p0.text = title
    p0.font.size = Pt(title_size)
    p0.font.bold = True
    p0.font.color.rgb = NAVY

    if body:
        for line in body.split("\n"):
            p = tf.add_paragraph()
            p.text = line
            p.font.size = Pt(body_size)
            p.font.color.rgb = SLATE
            p.space_before = Pt(4)
    return card


def add_kpi_tile(slide, left, top, width, height, label: str, big_val: str, sub: str, color=TEAL):
    card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    card.adjustments[0] = 0.04
    card.fill.solid()
    card.fill.fore_color.rgb = WHITE
    card.line.color.rgb = BORDER

    strip = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(0.09))
    strip.fill.solid()
    strip.fill.fore_color.rgb = color
    strip.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(left + 0.14), Inches(top + 0.16), Inches(width - 0.28), Inches(height - 0.24))
    tf = tb.text_frame
    tf.word_wrap = True

    p0 = tf.paragraphs[0]
    p0.text = label.upper()
    p0.font.size = Pt(9.5)
    p0.font.bold = True
    p0.font.color.rgb = SLATE

    p1 = tf.add_paragraph()
    p1.text = big_val
    p1.font.size = Pt(28)
    p1.font.bold = True
    p1.font.color.rgb = color
    p1.space_before = Pt(4)

    p2 = tf.add_paragraph()
    p2.text = sub
    p2.font.size = Pt(10.5)
    p2.font.color.rgb = SLATE
    p2.space_before = Pt(4)


def add_arrow(slide, left, top, width=0.35, height=0.28, color=TEAL):
    arr = slide.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(left), Inches(top), Inches(width), Inches(height))
    arr.fill.solid()
    arr.fill.fore_color.rgb = color
    arr.line.fill.background()


def build(out_path: Path):
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    # =========================================================================
    # SLIDE 1: TITLE
    # =========================================================================
    s1 = prs.slides.add_slide(blank)
    set_bg(s1, NAVY)
    band = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(5.35), Inches(13.333), Inches(0.08))
    band.fill.solid(); band.fill.fore_color.rgb = TEAL; band.line.fill.background()

    tb = s1.shapes.add_textbox(Inches(0.85), Inches(1.25), Inches(11.6), Inches(3.9))
    tf = tb.text_frame; tf.word_wrap = True
    p = tf.paragraphs[0]
    p.text = "DIGGIBYTE AI DAY HACKATHON  ·  PROBLEM STATEMENT DE-078"
    p.font.size = Pt(13); p.font.bold = True; p.font.color.rgb = RGBColor(94, 234, 212)

    p2 = tf.add_paragraph()
    p2.text = "Pharma Data Retention &\nLifecycle Governance Platform"
    p2.font.size = Pt(44); p2.font.bold = True; p2.font.color.rgb = WHITE; p2.space_before = Pt(14)

    p3 = tf.add_paragraph()
    p3.text = "Metadata-Driven Lakehouse  ·  Zero Silent Data Loss  ·  FDA/EMA Legal Hold Shield  ·  ALCOA+ Auditability"
    p3.font.size = Pt(17); p3.font.color.rgb = RGBColor(203, 213, 225); p3.space_before = Pt(18)

    # 4 bottom pills
    pills = [
        ("55% Data Eng", "Metadata-Driven 4-Task DAG"),
        ("15% Data Sci", "ML Anomaly & Purge Risk"),
        ("15% BI & App", "Table-Wise Gold Dashboards"),
        ("15% AI & Dev", "Playbook + Grounded Briefs"),
    ]
    for idx, (h, s) in enumerate(pills):
        x = 0.85 + idx * 2.95
        box = s1.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(5.7), Inches(2.7), Inches(1.05))
        box.adjustments[0] = 0.08
        box.fill.solid(); box.fill.fore_color.rgb = RGBColor(19, 53, 94)
        box.line.color.rgb = TEAL; box.line.width = Pt(1.2)
        btf = box.text_frame; btf.word_wrap = True
        bp0 = btf.paragraphs[0]; bp0.text = h; bp0.font.size = Pt(14); bp0.font.bold = True; bp0.font.color.rgb = RGBColor(94, 234, 212)
        bp1 = btf.add_paragraph(); bp1.text = s; bp1.font.size = Pt(11); bp1.font.color.rgb = WHITE

    meta = s1.shapes.add_textbox(Inches(0.85), Inches(4.75), Inches(11.6), Inches(0.45))
    mp = meta.text_frame.paragraphs[0]
    mp.text = "Presenter: Tejas Gokul Gunjal   |   Catalog: tejas_gunjal   |   Databricks Serverless & Apps"
    mp.font.size = Pt(12); mp.font.color.rgb = RGBColor(148, 163, 184)

    # =========================================================================
    # SLIDE 2: WHAT IS THE USE CASE? (THE BUSINESS PROBLEM)
    # =========================================================================
    s2 = prs.slides.add_slide(blank); set_bg(s2)
    add_header(s2, "01 · Business Use Case", "Why Pharma Data Retention Fails Today", "Regulated pharma data spans ERP shipments, patient safety alerts, and legal hold letters — manual governance creates regulatory risk.")

    add_card(
        s2, 0.55, 1.85, 3.9, 3.45,
        "Compliance & Legal Risk",
        "• FDA 21 CFR Part 11/211 & EMA require 5–15 yr retention (99 yr on Legal Holds).\n• Legacy cleanup scripts blindly request purges without checking active holds or open safety cases.\n• Deleting 1 held record = severe audit finding.",
        top_color=RED, bg_color=WHITE,
    )
    add_card(
        s2, 4.7, 1.85, 3.9, 3.45,
        "Data Architecture Gaps",
        "• Fragmented formats: ERP CSVs, JSONL safety streams, and plain-text legal letters.\n• Silent data drops, duplicate replays, and unexpected column renames break brittle ETL.\n• No end-to-end row reconciliation or lineage.",
        top_color=AMBER, bg_color=WHITE,
    )
    add_card(
        s2, 8.85, 1.85, 3.9, 3.45,
        "Operational Alert Fatigue",
        "• Teams waste hours manually checking spreadsheets.\n• Cannot distinguish transient network delays from source defects or policy conflicts.\n• Repetitive issues (duplicates, known aliases) keep paging engineers.",
        top_color=NAVY, bg_color=WHITE,
    )

    add_card(
        s2, 0.55, 5.55, 12.2, 1.35,
        "Our Design Goal (Business User + Data Architect + Developer Mindset)",
        "Build a reusable, metadata-driven lakehouse guard that ingests multi-format feeds with ZERO silent loss, enforces retention/archival/legal-hold rules in dry-run safe mode, auto-handles safe recurring patterns via AI, and gives auditors immutable SHA-256 proof.",
        top_color=TEAL, bg_color=TEAL_LIGHT,
    )
    add_footer(s2, 2)

    # =========================================================================
    # SLIDE 3: HOW WE DID IT — THE 10-RECORD STORY
    # =========================================================================
    s3 = prs.slides.add_slide(blank); set_bg(s3)
    add_header(s3, "02 · How It Works", "Follow Two Real Batches (10 ERP + 10 Safety + 4 Policy Docs)", "Clean, human-verifiable landing data in /Volumes/tejas_gunjal/raw/landing/ — zero data generation inside the pipeline.")

    add_card(
        s3, 0.55, 1.85, 5.85, 4.95,
        "DAY 1 · BATCH_001 (Happy Path Baseline)",
        "• 5 clean ERP drug batch records:\n"
        "   - ERP-001, ERP-005 → ACTIVE (within hot window)\n"
        "   - ERP-002 → ARCHIVE_ELIGIBLE (>3y past expiry)\n"
        "   - ERP-003 → DELETE_ELIGIBLE_REVIEW (>7y past expiry)\n"
        "   - ERP-004 → LEGAL_HOLD_LOCKED (FDA Hold LH-2026-04)\n\n"
        "• 5 clean Safety & Cold-Chain events (on-time)\n"
        "• SOP Policy + FDA Hold LH-2026-04 parsed by AI\n\n"
        "Result: 0 quarantined, 0 duplicates, Risk Score = 11.4 / 100 (LOW)",
        top_color=TEAL, bg_color=GREEN_BG,
    )
    add_card(
        s3, 6.85, 1.85, 5.9, 4.95,
        "DAY 2 · BATCH_002 (5 Realistic Controlled Faults)",
        "1. Schema Evolution: lot_number renamed to batch_lot_id +\n"
        "   new cold_chain_breach_flag added → AI maps at 0.85 sim.\n"
        "2. Duplicate Replay: ERP-005 & PV-001 replayed → safely deduped.\n"
        "3. Malformed Data: ERP-008 (inverted dates), ERP-009 (qty -250),\n"
        "   PV-008 (null lot), PV-009 (bad severity) → Quarantined.\n"
        "4. Late Arrivals: PV-006 (121h), PV-007 (75h) → SLA Breach tag.\n"
        "5. CRITICAL COLLISION: Legacy script sets source_purge_request=true\n"
        "   on ERP-006 (FDA Hold) & ERP-007 (EMA Hold + Open AE)!\n\n"
        "Result: Unsafe purge BLOCKED → PURGE_BLOCKED_EXCEPTION",
        top_color=RED, bg_color=RED_BG,
    )
    add_footer(s3, 3)

    # =========================================================================
    # SLIDE 4: METADATA-DRIVEN ARCHITECTURE (INFOGRAPHIC FLOW)
    # =========================================================================
    s4 = prs.slides.add_slide(blank); set_bg(s4)
    add_header(s4, "03 · Metadata-Driven Architecture", "One 4-Task Serverless Pipeline Governing All Sources", "Add 1 row to config/pipeline_metadata.csv (and pipeline_metadata_registry) to onboard a 4th dataset — zero code rewrite.")

    # Config Banner
    add_card(
        s4, 0.55, 1.75, 12.2, 0.9,
        "Control Plane: config/pipeline_metadata.csv  →  tejas_gunjal.config.pipeline_metadata_registry",
        "Stores source_format, source_path, bronze_table, silver_table, gold_table, silver_notebook_path, gold_notebook_path, retention_years, archive_after_years, sla_hours, delete_mode.",
        top_color=NAVY, bg_color=WHITE, title_size=12, body_size=10.5,
    )

    # 4 Task Boxes + Arrows
    tasks = [
        ("Task 1\n01_bronze_loader", "SINGLE generic notebook.\nLoops config table.\nLoads CSV, JSONL, TXT\nwith SHA-256 hash +\nAI policy extraction.", NAVY),
        ("Task 2\n02_silver_orchestrator", "Reads silver_notebook_path\nfrom config & runs via\ndbutils.notebook.run():\n• silver_erp\n• silver_pv\n• silver_policy", TEAL),
        ("Task 3\n03_gold_orchestrator", "Reads gold_notebook_path\nfrom config & runs via\ndbutils.notebook.run():\n• gold_erp_lifecycle\n• gold_pv_safety\n• gold_policy_holds", BLUE),
        ("Task 4\n04_recon_ml_and_audit", "Loops config table for\nBronze→Silver→Gold\nreconciliation, ML risk,\nAI incident briefs,\nPlaybook & 9 checks.", GREEN),
    ]
    for i, (t, b, col) in enumerate(tasks):
        x = 0.55 + i * 3.12
        add_card(s4, x, 2.95, 2.75, 2.75, t, b, top_color=col, title_size=12.5, body_size=10.5)
        if i < 3:
            add_arrow(s4, x + 2.78, 4.18, width=0.30, height=0.25, color=TEAL)

    add_card(
        s4, 0.55, 5.95, 12.2, 1.0,
        "Verified Databricks Job: DE-078 Metadata-Driven Pharma Retention Pipeline (Job ID: 1017337052610584)",
        "Run 629659082780326 completed 4/4 tasks GREEN (100% Serverless Compute · Zero laptop dependency).",
        top_color=TEAL, bg_color=TEAL_LIGHT, title_size=12, body_size=11,
    )
    add_footer(s4, 4)

    # =========================================================================
    # SLIDE 5: AI IN EVERY LAYER + AUTO-PILOT PLAYBOOK
    # =========================================================================
    s5 = prs.slides.add_slide(blank); set_bg(s5)
    add_header(s5, "04 · Meaningful, Grounded AI", "AI in Every Layer — Hash-Cached & Strictly Budget-Guarded", "Every AI output cites real table IDs and counts. Delta hash-caching keeps retries at $0 (< $0.03 spent out of $40.00 cap).")

    ai_cards = [
        ("1. Bronze Policy Extraction", "Model: claude-haiku-5-5\n\nParses unstructured SOP & FDA/EMA Hold letters into retention years, hold flags, and exact affected lot numbers.", NAVY),
        ("2. Silver Embeddings", "Model: bge-large-en\n\nDetects column renames (batch_lot_id → lot_number) and links near-duplicate hold addendums (0.89 similarity).", TEAL),
        ("3. ML Risk + Rationale", "Isolation Forest + Z-Score\n\nScores batch anomalies & record purge risk (0–100); Haiku explains exact feature drivers in plain English.", BLUE),
        ("4. Gold Briefs & Copilot", "Model: claude-sonnet-5-5\n\nSummarizes each incident into root cause (Technical vs Source vs Policy) + safe action; powers grounded Copilot.", GREEN),
    ]
    for i, (t, b, c) in enumerate(ai_cards):
        add_card(s5, 0.55 + i * 3.1, 1.85, 2.9, 2.55, t, b, top_color=c, title_size=12.5, body_size=10.5)

    add_card(
        s5, 0.55, 4.65, 8.25, 2.25,
        "AI Auto-Remediation Playbook (Stopping Repetitive Manual Work)",
        "• PB-001 Duplicate Replays → AUTO_PILOT_ACTIVE (auto-skipped via SHA-256, 0 human tickets)\n"
        "• PB-002 Known Column Alias → READY_FOR_AUTO_PILOT (auto-applied after 1st steward approval)\n"
        "• PB-003 Late Arrival SLA → AUTO_PILOT_ACTIVE (auto-ingested & tagged, no false pipeline halt)\n"
        "• PB-004 Near-Duplicate Hold Addendum → AUTO_PILOT_ACTIVE (auto-linked via embeddings)\n"
        "• PB-005 Legal Hold / Delete Collision → HUMAN_GATE_ENFORCED (NEVER auto-deletes!)",
        top_color=AMBER, bg_color=AMBER_BG, title_size=13, body_size=10.5,
    )
    add_kpi_tile(s5, 9.05, 4.65, 3.7, 2.25, "AI Spend vs $40 Cap", "$0.027", "99.9% budget saved via Delta hash cache + tiered Haiku/Sonnet routing", TEAL)
    add_footer(s5, 5)

    # =========================================================================
    # SLIDE 6: TABLE-WISE RECONCILIATION & QUALITY PROOF
    # =========================================================================
    s6 = prs.slides.add_slide(blank); set_bg(s6)
    add_header(s6, "05 · Engineering & DQ Proof", "Zero Silent Data Loss Across All 3 Domain Gold Tables", "Table-wise Bronze → Silver → Quarantine → Duplicate → Gold reconciliation verifies 0 unaccounted rows.")

    add_card(
        s6, 0.55, 1.85, 3.9, 2.95,
        "Gold 1: ERP Batch Shipments\n(record_lifecycle_ledger)",
        "• Bronze Raw: 10 CSV rows\n"
        "• Silver Valid: 7  |  Quarantined: 2  |  Dupes: 1\n"
        "• Gold Output: 7\n"
        "   - 2 Active | 1 Archive Ready | 1 Delete Review\n"
        "   - 1 Legal Hold Locked | 2 Purge Blocked\n"
        "• Variance: 0  (PASS / HEALTHY)",
        top_color=NAVY, title_size=13, body_size=11,
    )
    add_card(
        s6, 4.7, 1.85, 3.9, 2.95,
        "Gold 2: Safety & Cold Chain\n(pv_safety_retention_gold)",
        "• Bronze Raw: 10 JSONL events\n"
        "• Silver Valid: 7  |  Quarantined: 2  |  Dupes: 1\n"
        "• Gold Output: 7\n"
        "   - 3 Locked Open Investigations\n"
        "   - 2 Late SLA Breaches (>48h)\n"
        "• Variance: 0  (PASS / HEALTHY)",
        top_color=TEAL, title_size=13, body_size=11,
    )
    add_card(
        s6, 8.85, 1.85, 3.9, 2.95,
        "Gold 3: Policies & Legal Holds\n(policy_hold_coverage_gold)",
        "• Bronze Raw: 4 TXT manifests\n"
        "• Silver Rules: 4  |  Quarantined: 0  |  Dupes: 0\n"
        "• Gold Output: 4\n"
        "   - LH-2026-04 shields 2 ERP + 2 PV\n"
        "   - LH-2026-09 shields 1 ERP + 1 PV\n"
        "• Variance: 0  (PASS / HEALTHY)",
        top_color=BLUE, title_size=13, body_size=11,
    )

    add_card(
        s6, 0.55, 5.05, 12.2, 1.85,
        "Automated Quality Gate (04_recon_ml_and_audit) — 9 / 9 Hard Assertions PASS",
        "T1 Table-Wise Recon Healthy (3/3)   ·   T2 Exact 10 ERP Rows   ·   T3 Exact 10 PV Rows   ·   T4 Zero Unsafe Deletes\n"
        "T5 Purges Blocked (2)   ·   T6 Quarantine Preserved (4)   ·   T7 Duplicates Caught (2)   ·   T8 PB-005 Human-Gated   ·   T9 AI Budget < $40",
        top_color=GREEN, bg_color=GREEN_BG, title_size=13, body_size=11.5,
    )
    add_footer(s6, 6)

    # =========================================================================
    # SLIDE 7: EXECUTIVE APP & AUDIT EVIDENCE
    # =========================================================================
    s7 = prs.slides.add_slide(blank); set_bg(s7)
    add_header(s7, "06 · User Experience", "6-Tab Databricks App for Business, QA & Auditors", "Live at pharma-retention-guard-tejas-7474644116043573.aws.databricksapps.com (OAuth User Attribution).")

    app_tabs = [
        ("1. Executive Summary", "Plain-English KPIs (Ingested, Clean, Quarantined, Archive Ready, Blocked Purges, 0 Lost), volume funnel & domain health."),
        ("2. Dataset Explorer", "Table-wise Gold 1 / 2 / 3 dashboards with record-level sub-tabs (Quarantined, Archive Ready, Delete Review, Held) + CSV export + Dry-Run Archive."),
        ("3. Approvals & Automation", "Grounded AI incident briefs + Safe Approvals (updates Gold ledger & schema registry live) + Pattern Replay verification."),
        ("4. Audit Evidence", "Dedicated ALCOA+ proof pack: immutable SHA-256 approval trail, table-wise & batch recon, quarantine log, ML eval & run logs + CSV exports."),
        ("5. Record Lineage", "Trace any record_id from raw Bronze JSON → Silver validation → linked Safety events → ML risk score → Gold disposition."),
        ("6. Compliance Copilot", "Natural-language Q&A backed by claude-sonnet-5-5 strictly grounded in all 3 Gold tables, quarantine, holds & playbook."),
    ]
    for idx, (t, b) in enumerate(app_tabs):
        col = idx % 3
        row = idx // 3
        add_card(s7, 0.55 + col * 4.15, 1.85 + row * 2.55, 3.9, 2.3, t, b, top_color=TEAL if row == 0 else NAVY, title_size=13, body_size=10.8)
    add_footer(s7, 7)

    # =========================================================================
    # SLIDE 8: BUSINESS IMPACT
    # =========================================================================
    s8 = prs.slides.add_slide(blank); set_bg(s8)
    add_header(s8, "07 · Impact Potential", "Measurable Business, Compliance & Engineering Impact", "Built to protect regulated pharma records, eliminate repetitive triage, and scale via configuration.")

    add_kpi_tile(s8, 0.55, 1.95, 2.9, 2.2, "Silent Data Loss", "0 Rows", "100% Bronze-Silver-Gold reconciliation across all 3 feeds", TEAL)
    add_kpi_tile(s8, 3.65, 1.95, 2.9, 2.2, "Illegal Purges Stopped", "2 / 2", "100% of hold-colliding cleanup requests blocked safely", RED)
    add_kpi_tile(s8, 6.75, 1.95, 2.9, 2.2, "Modeled Exposure Saved", "$50K+", "At illustrative $25K/record ($400K+ at scale)", AMBER)
    add_kpi_tile(s8, 9.85, 1.95, 2.9, 2.2, "Onboarding Effort", "1 Row", "Add 1 CSV config row to onboard new sources/Gold tables", NAVY)

    add_card(
        s8, 0.55, 4.45, 12.2, 2.35,
        "Why Judges Can Trust This Solution",
        "• Business Users get plain-English outcomes, exact affected record lists, CSV audit exports, and 1-click dry-run controls.\n"
        "• Data Architects get a true metadata-driven Lakehouse (Single Bronze Loader + Dynamic Silver/Gold Orchestrators + ALCOA+ SHA-256 trail).\n"
        "• Developers get clean modular notebooks, idempotent deduplication, structured logs, and a 9/9 automated quality gate.",
        top_color=TEAL, bg_color=WHITE, title_size=14, body_size=12,
    )
    add_footer(s8, 8)

    # =========================================================================
    # SLIDE 9: ASSUMPTIONS, LIMITATIONS & ROADMAP
    # =========================================================================
    s9 = prs.slides.add_slide(blank); set_bg(s9)
    add_header(s9, "08 · Transparency & Next Steps", "Explicit Assumptions, Limitations & Production Roadmap", "Honest boundaries for the 3-hour prototype and clear path to enterprise rollout.")

    add_card(
        s9, 0.55, 1.9, 5.9, 4.9,
        "Explicit Assumptions & Limitations",
        "• Synthetic Data Only: 10 ERP + 10 Safety + 4 Policy docs (zero patient or production PII).\n\n"
        "• Dry-Run Safe Mode: Archiving & purge blocks update Gold status and write SHA-256 audit logs without physically deleting files.\n\n"
        "• DQ Execution: DQ rules are cataloged in config.dq_rule_registry and enforced by rule_id in Silver notebooks (vs dynamic SQL eval).\n\n"
        "• Illustrative Metrics: $25K/record fine exposure and n=15 synthetic ML benchmark used for demonstration.",
        top_color=AMBER, bg_color=WHITE, title_size=14, body_size=11.5,
    )
    add_card(
        s9, 6.85, 1.9, 5.9, 4.9,
        "Production Roadmap",
        "1. Streaming & Auto Loader: Replace batch landing scan with Databricks Auto Loader (cloudFiles) for continuous ingestion.\n\n"
        "2. Real Cold-Tier Archival: Connect approved ARCHIVED_COLD_DRY_RUN decisions to S3 Glacier / lifecycle storage policies.\n\n"
        "3. Dual-Approver RBAC: Enforce separate QA + Legal SSO sign-offs before physical disposition.\n\n"
        "4. Proactive Alerts via MCP: Push CRITICAL hold collisions directly to Slack / Microsoft 365 & ServiceNow.",
        top_color=TEAL, bg_color=WHITE, title_size=14, body_size=11.5,
    )
    add_footer(s9, 9)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(out_path))
    print(f"DECK_CREATED: {out_path}")


if __name__ == "__main__":
    build(Path(__file__).resolve().parent / "DE078_Pharma_Retention_Guard.pptx")
