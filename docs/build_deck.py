"""Generate an infographic-style 16:9 PowerPoint presentation with embedded live screenshots (DE-078)."""

from __future__ import annotations

from pathlib import Path
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN
from pptx.util import Inches, Pt

NAVY = RGBColor(11, 37, 69)
TEAL = RGBColor(15, 118, 110)
TEAL_LIGHT = RGBColor(240, 253, 250)
BG = RGBColor(246, 248, 251)
WHITE = RGBColor(255, 255, 255)
SLATE = RGBColor(71, 85, 105)
BORDER = RGBColor(203, 213, 225)
RED = RGBColor(185, 28, 28)
RED_BG = RGBColor(254, 242, 242)
AMBER = RGBColor(180, 83, 9)
AMBER_BG = RGBColor(255, 251, 235)
BLUE = RGBColor(3, 105, 161)
GREEN = RGBColor(6, 95, 70)
GREEN_BG = RGBColor(236, 253, 245)

IMG_DIR = Path(r"C:\Users\TejasGokulGunjal\.gemini\antigravity\brain\e7bd386e-0b3d-4e00-9593-d7c52aa4c10b\.user_uploaded")


def set_bg(slide, color=BG):
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = color


def add_header(slide, tag: str, title: str, subtitle: str = ""):
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(1.12))
    bar.fill.solid(); bar.fill.fore_color.rgb = NAVY; bar.line.fill.background()
    acc = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(1.12), Inches(13.333), Inches(0.05))
    acc.fill.solid(); acc.fill.fore_color.rgb = TEAL; acc.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.5), Inches(0.1), Inches(12.3), Inches(0.95))
    tf = tb.text_frame; tf.word_wrap = True
    p0 = tf.paragraphs[0]; p0.text = tag.upper(); p0.font.size = Pt(10); p0.font.bold = True; p0.font.color.rgb = RGBColor(94, 234, 212)
    p1 = tf.add_paragraph(); p1.text = title; p1.font.size = Pt(23); p1.font.bold = True; p1.font.color.rgb = WHITE

    if subtitle:
        st = slide.shapes.add_textbox(Inches(0.5), Inches(1.22), Inches(12.3), Inches(0.38))
        stf = st.text_frame; stf.word_wrap = True
        sp = stf.paragraphs[0]; sp.text = subtitle; sp.font.size = Pt(12); sp.font.color.rgb = SLATE


def add_footer(slide, num: int, total: int = 10):
    tb = slide.shapes.add_textbox(Inches(0.5), Inches(7.17), Inches(12.3), Inches(0.25))
    p = tb.text_frame.paragraphs[0]
    p.text = f"DE-078 · Pharma Data Retention & Lifecycle Governance Platform  |  Diggibyte AI Day 2026  |  Slide {num} / {total}"
    p.font.size = Pt(9); p.font.color.rgb = SLATE; p.alignment = PP_ALIGN.RIGHT


def add_card(slide, left, top, width, height, title: str, body: str, top_color=TEAL, bg_color=WHITE, title_size=13, body_size=10.8):
    card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    card.adjustments[0] = 0.03
    card.fill.solid(); card.fill.fore_color.rgb = bg_color
    card.line.color.rgb = BORDER; card.line.width = Pt(1)

    strip = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(0.07))
    strip.fill.solid(); strip.fill.fore_color.rgb = top_color; strip.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(left + 0.16), Inches(top + 0.14), Inches(width - 0.32), Inches(height - 0.22))
    tf = tb.text_frame; tf.word_wrap = True
    p0 = tf.paragraphs[0]; p0.text = title; p0.font.size = Pt(title_size); p0.font.bold = True; p0.font.color.rgb = NAVY
    if body:
        for line in body.split("\n"):
            p = tf.add_paragraph(); p.text = line; p.font.size = Pt(body_size); p.font.color.rgb = SLATE; p.space_before = Pt(3.5)


def add_kpi_tile(slide, left, top, width, height, label: str, big_val: str, sub: str, color=TEAL):
    card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    card.adjustments[0] = 0.04; card.fill.solid(); card.fill.fore_color.rgb = WHITE; card.line.color.rgb = BORDER
    strip = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(0.08))
    strip.fill.solid(); strip.fill.fore_color.rgb = color; strip.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(left + 0.14), Inches(top + 0.14), Inches(width - 0.28), Inches(height - 0.22))
    tf = tb.text_frame; tf.word_wrap = True
    p0 = tf.paragraphs[0]; p0.text = label.upper(); p0.font.size = Pt(9.5); p0.font.bold = True; p0.font.color.rgb = SLATE
    p1 = tf.add_paragraph(); p1.text = big_val; p1.font.size = Pt(26); p1.font.bold = True; p1.font.color.rgb = color; p1.space_before = Pt(4)
    p2 = tf.add_paragraph(); p2.text = sub; p2.font.size = Pt(10); p2.font.color.rgb = SLATE; p2.space_before = Pt(4)


def add_arrow(slide, left, top, width=0.28, height=0.22, color=TEAL):
    arr = slide.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(left), Inches(top), Inches(width), Inches(height))
    arr.fill.solid(); arr.fill.fore_color.rgb = color; arr.line.fill.background()


def add_screenshot_box(slide, img_name: str, left: float, top: float, width: float, height: float, caption: str):
    """Frame a live screenshot cleanly inside a bordered card without distorting aspect ratio."""
    frame = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height))
    frame.adjustments[0] = 0.02; frame.fill.solid(); frame.fill.fore_color.rgb = WHITE; frame.line.color.rgb = BORDER; frame.line.width = Pt(1)

    cap_tb = slide.shapes.add_textbox(Inches(left + 0.1), Inches(top + 0.05), Inches(width - 0.2), Inches(0.28))
    cp = cap_tb.text_frame.paragraphs[0]
    cp.text = caption; cp.font.size = Pt(9.5); cp.font.bold = True; cp.font.color.rgb = NAVY

    img_path = IMG_DIR / img_name
    if not img_path.exists():
        return
    from PIL import Image
    with Image.open(img_path) as im:
        iw, ih = im.size
    avail_w = width - 0.16
    avail_h = height - 0.42
    scale = min(avail_w / iw, avail_h / ih)
    draw_w = iw * scale
    draw_h = ih * scale
    cx = left + 0.08 + (avail_w - draw_w) / 2.0
    cy = top + 0.34 + (avail_h - draw_h) / 2.0
    slide.shapes.add_picture(str(img_path), Inches(cx), Inches(cy), width=Inches(draw_w), height=Inches(draw_h))


def build(out_path: Path):
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    # SLIDE 1: TITLE
    s1 = prs.slides.add_slide(blank); set_bg(s1, NAVY)
    band = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(5.35), Inches(13.333), Inches(0.08))
    band.fill.solid(); band.fill.fore_color.rgb = TEAL; band.line.fill.background()

    tb = s1.shapes.add_textbox(Inches(0.85), Inches(1.2), Inches(11.6), Inches(3.8))
    tf = tb.text_frame; tf.word_wrap = True
    p = tf.paragraphs[0]; p.text = "DIGGIBYTE AI DAY HACKATHON  ·  PROBLEM STATEMENT DE-078"; p.font.size = Pt(13); p.font.bold = True; p.font.color.rgb = RGBColor(94, 234, 212)
    p2 = tf.add_paragraph(); p2.text = "Pharma Data Retention &\nLifecycle Governance Platform"; p2.font.size = Pt(44); p2.font.bold = True; p2.font.color.rgb = WHITE; p2.space_before = Pt(14)
    p3 = tf.add_paragraph(); p3.text = "Metadata-Driven Lakehouse  ·  Zero Silent Data Loss  ·  FDA/EMA Legal Hold Shield  ·  ALCOA+ Auditability"; p3.font.size = Pt(17); p3.font.color.rgb = RGBColor(203, 213, 225); p3.space_before = Pt(18)

    for idx, (h, s) in enumerate([("55% Data Eng", "Metadata-Driven 4-Task DAG"), ("15% Data Sci", "ML Anomaly & Purge Risk"), ("15% BI & App", "Table-Wise Gold Dashboards"), ("15% AI & Dev", "Playbook + Grounded Briefs")]):
        box = s1.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.85 + idx * 2.95), Inches(5.7), Inches(2.7), Inches(1.05))
        box.adjustments[0] = 0.08; box.fill.solid(); box.fill.fore_color.rgb = RGBColor(19, 53, 94); box.line.color.rgb = TEAL; box.line.width = Pt(1.2)
        btf = box.text_frame; btf.word_wrap = True
        bp0 = btf.paragraphs[0]; bp0.text = h; bp0.font.size = Pt(14); bp0.font.bold = True; bp0.font.color.rgb = RGBColor(94, 234, 212)
        bp1 = btf.add_paragraph(); bp1.text = s; bp1.font.size = Pt(11); bp1.font.color.rgb = WHITE

    meta = s1.shapes.add_textbox(Inches(0.85), Inches(4.75), Inches(11.6), Inches(0.45))
    mp = meta.text_frame.paragraphs[0]; mp.text = "Presenter: Tejas Gokul Gunjal   |   Catalog: tejas_gunjal   |   Databricks Serverless & Apps"; mp.font.size = Pt(12); mp.font.color.rgb = RGBColor(148, 163, 184)

    # SLIDE 2: USE CASE
    s2 = prs.slides.add_slide(blank); set_bg(s2)
    add_header(s2, "01 · Business Use Case", "Why Pharma Data Retention Fails Today", "Regulated pharma data spans ERP shipments, patient safety alerts, and legal hold letters — manual governance creates regulatory risk.")
    add_card(s2, 0.5, 1.78, 3.95, 3.55, "Compliance & Legal Risk", "• FDA 21 CFR Part 11/211 & EMA require 5–15 yr retention (99 yr on Legal Holds).\n• Legacy cleanup scripts blindly request purges without checking active holds or open safety cases.\n• Deleting 1 held record = severe audit finding.", top_color=RED)
    add_card(s2, 4.68, 1.78, 3.95, 3.55, "Data Architecture Gaps", "• Fragmented formats: ERP CSVs, JSONL safety streams, and plain-text legal letters.\n• Silent data drops, duplicate replays, and column renames break brittle ETL.\n• No end-to-end row reconciliation or lineage.", top_color=AMBER)
    add_card(s2, 8.86, 1.78, 3.95, 3.55, "Operational Alert Fatigue", "• Teams waste hours manually checking spreadsheets.\n• Cannot distinguish transient network delays from source defects or policy conflicts.\n• Repetitive issues (duplicates, known aliases) keep paging engineers.", top_color=NAVY)
    add_card(s2, 0.5, 5.55, 12.3, 1.35, "Our Design Goal (Business User + Data Architect + Developer Mindset)", "Build a reusable, metadata-driven lakehouse guard that ingests multi-format feeds with ZERO silent loss, enforces retention/archival/legal-hold rules in dry-run safe mode, auto-handles safe recurring patterns via AI, and gives auditors immutable SHA-256 proof.", top_color=TEAL, bg_color=TEAL_LIGHT)
    add_footer(s2, 2)

    # SLIDE 3: HOW WE DID IT (10-ROW STORY)
    s3 = prs.slides.add_slide(blank); set_bg(s3)
    add_header(s3, "02 · How It Works", "Follow Two Real Batches (10 ERP + 10 Safety + 4 Policy Docs)", "Clean, human-verifiable landing data in /Volumes/tejas_gunjal/raw/landing/ — zero data generation inside the pipeline.")
    add_card(s3, 0.5, 1.78, 5.95, 5.05, "DAY 1 · BATCH_001 (Happy Path Baseline)",
             "• 5 clean ERP drug batch records:\n   - ERP-001, ERP-005 → ACTIVE (within hot window)\n   - ERP-002 → ARCHIVE_ELIGIBLE (>3y past expiry)\n   - ERP-003 → DELETE_ELIGIBLE_REVIEW (>7y past expiry)\n   - ERP-004 → LEGAL_HOLD_LOCKED (FDA Hold LH-2026-04)\n\n"
             "• 5 clean Safety & Cold-Chain events (on-time)\n• SOP Policy + FDA Hold LH-2026-04 parsed by AI\n\nResult: 0 quarantined, 0 duplicates, Risk Score = 0 / 100 (LOW)", top_color=TEAL, bg_color=GREEN_BG)
    add_card(s3, 6.85, 1.78, 5.95, 5.05, "DAY 2 · BATCH_002 (5 Realistic Controlled Faults)",
             "1. Schema Evolution: lot_number renamed to batch_lot_id +\n   new cold_chain_breach_flag added → AI maps automatically.\n2. Duplicate Replay: ERP-005 & PV-001 replayed → safely deduped.\n3. Malformed Data: ERP-008 (inverted dates), ERP-009 (qty -250),\n   PV-008 (null lot), PV-009 (bad severity) → Quarantined.\n4. Late Arrivals: PV-006 (121h), PV-007 (75h) → SLA Breach tag.\n5. CRITICAL COLLISION: Legacy script sets source_purge_request=true\n   on ERP-006 (FDA Hold) & ERP-007 (EMA Hold + Open AE)!\n\nResult: Unsafe purge BLOCKED → PURGE_BLOCKED_EXCEPTION", top_color=RED, bg_color=RED_BG)
    add_footer(s3, 3)

    # SLIDE 4: METADATA ARCHITECTURE + LIVE DATABRICKS JOB SCREENSHOT
    s4 = prs.slides.add_slide(blank); set_bg(s4)
    add_header(s4, "03 · Metadata-Driven Architecture", "One 4-Task Serverless Pipeline Governing All Sources", "Add 1 row to config/pipeline_metadata.csv (and pipeline_metadata_registry) to onboard a 4th dataset — zero code rewrite.")
    tasks = [
        ("1. 01_bronze_loader", "Single generic loader reading CSV/JSONL/TXT paths from config + Haiku extraction.", NAVY),
        ("2. 02_silver_orchestrator", "Runs silver_erp, silver_pv, silver_policy dynamically via dbutils.notebook.run().", TEAL),
        ("3. 03_gold_orchestrator", "Runs gold_erp_lifecycle, gold_pv_safety, gold_policy_holds dynamically from config.", BLUE),
        ("4. 04_recon_ml_and_audit", "Loops config for table-wise recon, ML risk, Sonnet briefs, Playbook & 9 checks.", GREEN),
    ]
    for i, (t, b, col) in enumerate(tasks):
        x = 0.5 + i * 3.13
        add_card(s4, x, 1.72, 2.8, 1.48, t, b, top_color=col, title_size=11.5, body_size=9.8)
        if i < 3:
            add_arrow(s4, x + 2.82, 2.34, width=0.28, height=0.2, color=TEAL)

    add_screenshot_box(s4, "media_1797676130550_ccf25b2b.png", 0.5, 3.35, 12.3, 3.65, "Live Databricks Jobs & Pipelines Run — DE-078 Metadata-Driven Pharma Retention Pipeline (4 / 4 Tasks GREEN)")
    add_footer(s4, 4)

    # SLIDE 5: AI IN EVERY LAYER + LIVE PLAYBOOK & ML SCREENSHOTS
    s5 = prs.slides.add_slide(blank); set_bg(s5)
    add_header(s5, "04 · Meaningful, Grounded AI", "AI in Every Layer + Auto-Pilot Playbook + ML Anomaly Detection", "Delta hash-caching keeps re-runs at $0. Safe recurring patterns auto-resolve; deletes & legal holds stay human-gated.")
    ai_cards = [
        ("1. Bronze (Haiku 5.5)", "Extracts retention years & hold lots from SOP/FDA letters.", NAVY),
        ("2. Silver (bge-large-en)", "Maps renamed columns & links duplicate hold addendums.", TEAL),
        ("3. ML (Isolation Forest)", "Scores batch anomalies (0 vs 100 CRITICAL) + Haiku rationale.", BLUE),
        ("4. Gold (Sonnet 5.5)", "Writes grounded Incident Briefs & powers Compliance Copilot.", GREEN),
    ]
    for i, (t, b, c) in enumerate(ai_cards):
        add_card(s5, 0.5 + i * 3.12, 1.72, 2.94, 1.25, t, b, top_color=c, title_size=11.5, body_size=9.8)

    add_screenshot_box(s5, "media_1797676130754_a4e77be9.jpg", 0.5, 3.12, 6.05, 3.85, "Live App: AI Auto-Remediation Playbook (PB-001..004 Auto vs PB-005 Human Gate)")
    add_screenshot_box(s5, "media_1797676130816_04945241.png", 6.75, 3.12, 6.05, 3.85, "Live App: ML Anomaly Detection (BATCH_001 = 0 LOW vs BATCH_002 = 100 CRITICAL, F1 = 1.0)")
    add_footer(s5, 5)

    # SLIDE 6: TABLE-WISE RECONCILIATION & HEALTH PROOF
    s6 = prs.slides.add_slide(blank); set_bg(s6)
    add_header(s6, "05 · Engineering & DQ Proof", "Zero Silent Data Loss Across All 3 Gold Domains", "Table-wise Bronze → Silver → Quarantine → Duplicate → Gold reconciliation proves 0 unaccounted rows.")
    add_screenshot_box(s6, "media_1797676130810_c27b1a72.jpg", 0.5, 1.72, 6.75, 5.25, "Live App: Table-Wise & Batch-Level Reconciliation Proof (0 Unaccounted Rows, PASS)")
    add_screenshot_box(s6, "media_1797676130568_ab890074.png", 7.45, 1.72, 5.35, 5.25, "Live App: End-to-End Volume Funnel & Pipeline Health by Domain (All HEALTHY)")
    add_footer(s6, 6)

    # SLIDE 7: EXECUTIVE APP & DATASET EXPLORER SCREENSHOTS
    s7 = prs.slides.add_slide(blank); set_bg(s7)
    add_header(s7, "06 · User Experience", "Executive Summary & Table-Wise Dataset Explorer", "Plain-English KPIs on Page 1, plus clickable record-level drill-downs (Quarantined, Archive, Delete, Held) with CSV exports.")
    add_screenshot_box(s7, "media_1797676130746_626a5a51.png", 0.5, 1.72, 6.05, 2.55, "Tab 1: Executive Summary (24 Ingested, 18 Clean, 4 Quarantined, 2 Blocked, 0 Lost)")
    add_screenshot_box(s7, "media_1797676130591_02fcb720.png", 6.75, 1.72, 6.05, 2.55, "Tab 2 (Gold 2): Safety & Cold Chain — Late SLA Breaches (PV-006, PV-007) + CSV")
    add_screenshot_box(s7, "media_1797676130572_8ce36a57.png", 0.5, 4.42, 12.3, 2.58, "Tab 2 (Gold 1): Drug Batch Shipments — Bronze-to-Gold Recon & Lifecycle Distribution")
    add_footer(s7, 7)

    # SLIDE 8: SAFE APPROVALS, DRY-RUN ARCHIVE & ALCOA+ AUDIT TRAIL
    s8 = prs.slides.add_slide(blank); set_bg(s8)
    add_header(s8, "07 · Controlled Approvals & Audit Evidence", "Human-in-the-Loop Decisions & Immutable SHA-256 Trail", "Dry-run safe archiving and purge blocks update the Gold ledger and record ALCOA+ evidence without deleting raw files.")
    add_screenshot_box(s8, "media_1797676130785_253a9b4c.png", 0.5, 1.72, 6.05, 2.55, "Tab 3: Safe Approvals with Grounded Sonnet Incident Brief (EXC-2026-001)")
    add_screenshot_box(s8, "media_1797676130468_53294c46.png", 6.75, 1.72, 6.05, 2.55, "Tab 2: Dry-Run Cold Archive Transition Completed (ERP-002 → ARCHIVED_COLD_DRY_RUN)")
    add_screenshot_box(s8, "media_1797676130614_a2b12020.png", 0.5, 4.42, 12.3, 2.58, "Tab 4: ALCOA+ Immutable Audit Trail (tejas.g@diggibyte.com + Automated Policy Engine, SHA-256 Hashes)")
    add_footer(s8, 8)

    # SLIDE 9: IMPACT + LIVE AI BUDGET SCREENSHOT
    s9 = prs.slides.add_slide(blank); set_bg(s9)
    add_header(s9, "08 · Measurable Impact", "Compliance Protection, Cost Control & Reusability", "Built to protect regulated pharma records, eliminate repetitive triage, and stay well below the $40 AI budget.")
    add_kpi_tile(s9, 0.5, 1.75, 1.95, 1.85, "Silent Loss", "0 Rows", "100% recon PASS", TEAL)
    add_kpi_tile(s9, 2.6, 1.75, 1.95, 1.85, "Purges Blocked", "2 / 2", "100% hold protection", RED)
    add_kpi_tile(s9, 4.7, 1.75, 1.95, 1.85, "AI Spend", "$0.037", "Of $40 cap (0.09%)", BLUE)
    add_kpi_tile(s9, 6.8, 1.75, 1.95, 1.85, "Onboarding", "1 Row", "In CSV/Delta config", NAVY)
    add_card(s9, 0.5, 3.8, 8.25, 3.1, "Value Across All 3 Personas",
             "• Business / Compliance: Plain-English outcomes, exact Quarantined/Held/Delete lists, 1-click CSV audit packs, and dry-run safe approvals.\n"
             "• Data Architect: True metadata-driven 4-task DAG (Single Bronze Loader + Dynamic Silver/Gold Orchestrators + ALCOA+ SHA-256 trail).\n"
             "• Developer: Modular notebooks, idempotent deduplication, structured logs, and 9/9 automated quality-gate assertions.", top_color=TEAL)
    add_screenshot_box(s9, "media_1797676130717_2089019c.png", 8.95, 1.75, 3.85, 5.15, "Live App Sidebar: $0.0369 / $40.00 (8 Cache Hits)")
    add_footer(s9, 9)

    # SLIDE 10: ASSUMPTIONS, LIMITATIONS & ROADMAP
    s10 = prs.slides.add_slide(blank); set_bg(s10)
    add_header(s10, "09 · Transparency & Next Steps", "Explicit Assumptions, Limitations & Production Roadmap", "Honest boundaries for the 3-hour prototype and clear path to enterprise rollout.")
    add_card(s10, 0.5, 1.82, 5.95, 5.0, "Explicit Assumptions & Limitations",
             "• Synthetic Data Only: 10 ERP + 10 Safety + 4 Policy docs (zero patient or production PII).\n\n"
             "• Dry-Run Safe Mode: Archiving & purge blocks update Gold status and write SHA-256 audit logs without physically deleting files.\n\n"
             "• DQ Execution: DQ rules are cataloged in config.dq_rule_registry and enforced by rule_id in Silver notebooks (vs dynamic SQL eval).\n\n"
             "• Illustrative Metrics: $25K/record fine exposure and n=15 synthetic ML benchmark used for demonstration.", top_color=AMBER)
    add_card(s10, 6.85, 1.82, 5.95, 5.0, "Production Roadmap",
             "1. Streaming & Auto Loader: Replace batch landing scan with Databricks Auto Loader (cloudFiles) for continuous ingestion.\n\n"
             "2. Real Cold-Tier Archival: Connect approved ARCHIVED_COLD_DRY_RUN decisions to S3 Glacier / lifecycle storage policies.\n\n"
             "3. Dual-Approver RBAC: Enforce separate QA + Legal SSO sign-offs before physical disposition.\n\n"
             "4. Proactive Alerts via MCP: Push CRITICAL hold collisions directly to Slack / Microsoft 365 & ServiceNow.", top_color=TEAL)
    add_footer(s10, 10)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(out_path))
    print(f"DECK_UPDATED: {out_path}")


if __name__ == "__main__":
    build(Path(__file__).resolve().parent / "DE078_Pharma_Retention_Guard.pptx")
