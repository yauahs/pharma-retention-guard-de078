# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 1: Setup Unity Catalog & Generate Synthetic Multi-Format Data
# MAGIC - Creates/verifies schemas (`config`, `raw`, `bronze`, `silver`, `ml`, `gold`, `ops`) & Volume `/Volumes/tejas_gunjal/raw/landing`
# MAGIC - Seeds metadata-driven retention policy, DQ rule, and canonical schema registries
# MAGIC - Writes deterministic CSV + JSONL + SOP/FDA Hold TXT + ML benchmark files to `/Volumes/tejas_gunjal/raw/landing`

# COMMAND ----------

# MAGIC %run ./_common_dbx

# COMMAND ----------

import csv

t0 = time.time()
run_id = new_run_id("SETUP")

for sch in ["config", "raw", "bronze", "silver", "ml", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{sch}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.raw.landing")

# Ensure all core tables exist (idempotent)
for ddl in [
    f"CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.ai_response_cache (cache_key STRING, model_name STRING, step_name STRING, response_text STRING, created_at TIMESTAMP) USING DELTA",
    f"CREATE TABLE IF NOT EXISTS {CATALOG}.ops.ai_usage_log (run_id STRING, step_name STRING, model_name STRING, cache_key STRING, prompt_tokens INT, completion_tokens INT, est_cost_usd DOUBLE, cache_hit BOOLEAN, logged_at TIMESTAMP) USING DELTA",
    f"CREATE TABLE IF NOT EXISTS {CATALOG}.ops.pipeline_run_log (run_id STRING, batch_id STRING, run_mode STRING, stage STRING, status STRING, records_in INT, records_out INT, records_quarantined INT, records_deduped INT, duration_ms INT, message STRING, logged_at TIMESTAMP) USING DELTA",
]:
    spark.sql(ddl)

# Deterministic synthetic dataset written straight to UC Volume
SEED = 78
rng = random.Random(SEED)
ANCHOR_NOW = datetime(2026, 12, 19, 9, 0, 0, tzinfo=timezone.utc)
PRODUCTS = [
    ("0069-0150-01", "CardioVex 20mg Tablet", "ERP_BATCH_MANUFACTURING"),
    ("0071-0418-24", "OncoShield 100mg Vial", "CLINICAL_TRIAL_SUPPLY"),
    ("0009-7529-01", "NeuroCalm 50mg Capsule", "ERP_BATCH_MANUFACTURING"),
    ("0002-1433-80", "ImmunoGuard 250mg Pen", "ERP_BATCH_MANUFACTURING"),
    ("0085-4321-10", "CryoVax mRNA Dose", "CLINICAL_TRIAL_SUPPLY"),
]
CUSTOMERS = [
    ("HOSP-US-101", "Mayo Regional Medical Center"),
    ("HOSP-US-204", "Johns Hopkins Pharmacy Hub"),
    ("DIST-EU-309", "EuroPharm Cold Distribution GmbH"),
    ("CLIN-US-412", "Apex Oncology Trial Site 12"),
    ("HOSP-IN-508", "Apollo Specialty Care Network"),
]
HELD_LOTS_LH01 = ["LOT-2024-0005", "LOT-2024-0012", "LOT-2024-0019"]
HELD_LOTS_LH02 = ["LOT-2025-0008", "LOT-2024-0024", "LOT-2024-0031", "LOT-2019-0042"]

def _fmt_d(dt): return dt.strftime("%Y-%m-%d")
def _fmt_ts(dt): return dt.strftime("%Y-%m-%dT%H:%M:%SZ")

b1_erp, b1_pv, b1_pol = [], [], []
for i in range(1, 181):
    ndc, drug_name, domain = rng.choice(PRODUCTS)
    cust_id, cust_name = rng.choice(CUSTOMERS)
    if i <= 35:
        mfg = datetime(2016, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 320))
        exp = mfg + timedelta(days=365 * 2)
        lot_num = "LOT-2019-0042" if i == 12 else f"LOT-2019-{i:04d}"
    elif i <= 95:
        mfg = datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 360))
        exp = mfg + timedelta(days=365 * 2)
        lot_num = f"LOT-2024-{i:04d}"
    else:
        mfg = datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 500))
        exp = mfg + timedelta(days=365 * 3)
        lot_num = f"LOT-2025-{i:04d}"
    if i == 5: lot_num = "LOT-2024-0005"
    if i == 12: lot_num = "LOT-2024-0012"
    if i == 19: lot_num = "LOT-2024-0019"
    if i == 24: lot_num = "LOT-2024-0024"
    if i == 31: lot_num = "LOT-2024-0031"
    if i == 8: lot_num = "LOT-2025-0008"
    qty = rng.randint(200, 5000)
    price = round(rng.uniform(18.5, 420.0), 2)
    ing = ANCHOR_NOW - timedelta(hours=24, minutes=rng.randint(0, 180))
    b1_erp.append({
        "record_id": f"ERP-B1-{i:05d}", "lot_number": lot_num, "ndc_code": ndc,
        "product_name": drug_name, "domain": domain, "customer_id": cust_id, "customer_name": cust_name,
        "manufacture_date": _fmt_d(mfg), "expiry_date": _fmt_d(exp), "shipment_date": _fmt_d(mfg + timedelta(days=30)),
        "quantity_units": qty, "invoice_amount_usd": round(qty * price, 2),
        "contract_status": "CLOSED" if exp < ANCHOR_NOW - timedelta(days=365) else "ACTIVE",
        "qa_signature_present": "true", "source_purge_request": "true" if i in (1,2,3,4,6,7) else "false",
        "notes": "Routine hospital distribution shipment completed within GDP spec." if i % 15 != 0 else "Minor carton label re-inspection logged; QA approved release.",
        "event_ts": _fmt_ts(ing - timedelta(hours=rng.randint(1, 10))),
    })

for j in range(1, 91):
    lot = b1_erp[j - 1]["lot_number"]
    et = rng.choice(["ADVERSE_EVENT", "COLD_CHAIN_EXCURSION", "QUALITY_DEVIATION"])
    sev = rng.choice(["LOW", "LOW", "MEDIUM", "MEDIUM", "HIGH", "CRITICAL"])
    op = sev in ("HIGH", "CRITICAL") and (j % 2 == 0)
    if lot in HELD_LOTS_LH01:
        et, sev, op = "ADVERSE_EVENT", "CRITICAL", True
    edt = ANCHOR_NOW - timedelta(hours=rng.randint(4, 30))
    idt = ANCHOR_NOW - timedelta(hours=rng.randint(0, 3))
    b1_pv.append({
        "event_id": f"PV-B1-{j:05d}", "lot_number": lot,
        "domain": "PHARMACOVIGILANCE" if et == "ADVERSE_EVENT" else "COLD_CHAIN_TELEMETRY",
        "event_type": et, "severity": sev, "open_investigation": op,
        "event_date": _fmt_d(edt), "event_ts": _fmt_ts(edt),
        "sensor_metrics": {"min_temp_c": round(rng.uniform(1.2, 3.0), 1), "max_temp_c": round(rng.uniform(6.0, 14.2), 1), "excursion_minutes": rng.randint(25, 240) if et == "COLD_CHAIN_EXCURSION" else 0},
        "reporter": rng.choice(["MedWatch_Portal", "EU_EudraVigilance", "IoT_ColdHub_04", "Hospital_QA"]),
        "narrative": f"Safety review opened for {lot}." if op else f"Standard {et} closed for {lot}.",
        "ingested_at": _fmt_ts(idt),
    })

b1_pol = [
    {"doc_id": "SOP-RET-2026-V1", "doc_type": "RETENTION_SOP", "title": "Global Pharmaceutical Data Retention & Archival Policy v1.4", "effective_date": "2026-01-15",
     "content": "SOP-RET-2026-V1: ERP_BATCH_MANUFACTURING 7y past expiry; PHARMACOVIGILANCE 10y past event_date; COLD_CHAIN_TELEMETRY 5y; CLINICAL_TRIAL_SUPPLY 15y. Open investigations block ALL purges. Physical deletion requires QA + Legal approval."},
    {"doc_id": "LH-2026-04", "doc_type": "LEGAL_HOLD", "title": "FDA Warning Letter & Preservation Hold Notice LH-2026-04", "effective_date": "2026-11-02",
     "content": f"URGENT LEGAL PRESERVATION NOTICE LH-2026-04 (FDA ORA / Legal). Affected Lots: {', '.join(HELD_LOTS_LH01)}. Retention Override: 99 years (INDEFINITE until Legal release). Block all purge/delete jobs."},
]

def _b2(r, breach="N"):
    o = {("batch_lot_id" if k == "lot_number" else k): v for k, v in r.items()}
    o["cold_chain_breach_flag"] = breach
    return o

b2_erp = []
for i in range(1, 41):
    ndc, drug_name, domain = rng.choice(PRODUCTS)
    cust_id, cust_name = rng.choice(CUSTOMERS)
    mfg = datetime(2025, 3, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 260))
    exp = mfg + timedelta(days=365 * 3)
    qty = rng.randint(150, 3500)
    price = round(rng.uniform(22.0, 380.0), 2)
    br = "Y" if i % 9 == 0 else "N"
    b2_erp.append({
        "record_id": f"ERP-B2-{i:05d}", "batch_lot_id": f"LOT-2026-{i:04d}", "ndc_code": ndc,
        "product_name": drug_name, "domain": domain, "customer_id": cust_id, "customer_name": cust_name,
        "manufacture_date": _fmt_d(mfg), "expiry_date": _fmt_d(exp), "shipment_date": _fmt_d(mfg + timedelta(days=20)),
        "quantity_units": qty, "invoice_amount_usd": round(qty * price, 2), "contract_status": "ACTIVE",
        "qa_signature_present": "true", "source_purge_request": "false",
        "notes": "Cold chain alarm observed." if br == "Y" else "Normal Q4 2026 batch release.",
        "event_ts": _fmt_ts(ANCHOR_NOW - timedelta(hours=rng.randint(1, 6))), "cold_chain_breach_flag": br,
    })
for r in b1_erp[40:58]:
    d = _b2(r); d["event_ts"] = _fmt_ts(ANCHOR_NOW - timedelta(hours=2)); b2_erp.append(d)
for idx, r in enumerate([x for x in b1_erp if x["lot_number"] in set(HELD_LOTS_LH01 + HELD_LOTS_LH02)]):
    bad = _b2(r, "Y" if idx % 2 == 0 else "N")
    bad["record_id"] = f"ERP-B2-PURGE-{idx+1:03d}"
    bad["source_purge_request"] = "true"
    bad["qa_signature_present"] = "false"
    bad["notes"] = f"Automated legacy cleanup job marked {r['lot_number']} for immediate purge (AUTO-CLEAN-991)."
    bad["event_ts"] = _fmt_ts(ANCHOR_NOW - timedelta(minutes=45))
    b2_erp.append(bad)
for k in range(1, 16):
    spk = _b2(b1_erp[k]); spk["record_id"] = f"ERP-B2-SPK-{k:03d}"; spk["source_purge_request"] = "true"
    spk["notes"] = "Bulk automated purge candidate submitted by legacy ERP macro."
    spk["event_ts"] = _fmt_ts(ANCHOR_NOW - timedelta(minutes=30))
    b2_erp.append(spk)

base_mal = dict(b2_erp[0])
for tag, overrides in [
    ("BAD1", {"record_id": None, "batch_lot_id": "LOT-2026-BAD1"}),
    ("BAD2", {"record_id": "ERP-B2-BAD02", "batch_lot_id": None}),
    ("BAD3", {"record_id": "ERP-B2-BAD03", "batch_lot_id": "LOT-2026-BAD3", "manufacture_date": "2025-13-45"}),
    ("BAD4", {"record_id": "ERP-B2-BAD04", "batch_lot_id": "LOT-2026-BAD4", "manufacture_date": "2026-08-01", "expiry_date": "2024-08-01"}),
    ("BAD5", {"record_id": "ERP-B2-BAD05", "batch_lot_id": "LOT-2026-BAD5", "quantity_units": -250, "invoice_amount_usd": -8400.0}),
    ("BAD6", {"record_id": "ERP-B2-BAD06", "batch_lot_id": "LOT-2026-BAD6", "ndc_code": None, "quantity_units": 0, "invoice_amount_usd": 0.0}),
]:
    m = dict(base_mal); m.update(overrides); m["notes"] = f"Malformed test row {tag}"; b2_erp.append(m)

b2_pv = []
for i in range(1, 15):
    edt = ANCHOR_NOW - timedelta(hours=rng.randint(72, 160))
    b2_pv.append({
        "event_id": f"PV-B2-LATE-{i:04d}", "lot_number": HELD_LOTS_LH02[i - 1] if i <= 4 else f"LOT-2026-{i:04d}",
        "domain": "PHARMACOVIGILANCE" if i <= 6 else "COLD_CHAIN_TELEMETRY",
        "event_type": "ADVERSE_EVENT" if i <= 6 else "COLD_CHAIN_EXCURSION",
        "severity": "CRITICAL" if i <= 4 else rng.choice(["MEDIUM", "HIGH"]),
        "open_investigation": i <= 5, "event_date": _fmt_d(edt), "event_ts": _fmt_ts(edt),
        "sensor_metrics": {"min_temp_c": 1.8, "max_temp_c": 15.6 if i > 6 else 6.1, "excursion_minutes": 185 if i > 6 else 0},
        "reporter": "FDA_MedWatch_DelayedFeed",
        "narrative": "URGENT delayed safety signal; do NOT purge linked lot." if i <= 4 else "Delayed partner telemetry past 48h SLA.",
        "ingested_at": _fmt_ts(ANCHOR_NOW),
    })
for e in b1_pv[:10]:
    b2_pv.append(dict(e))
b2_pv.append({"event_id": "PV-B2-BAD01", "lot_number": None, "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "HIGH", "open_investigation": True, "event_date": _fmt_d(ANCHOR_NOW), "event_ts": _fmt_ts(ANCHOR_NOW), "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 7.0, "excursion_minutes": 0}, "reporter": "Partner_API", "narrative": "Missing lot_number", "ingested_at": _fmt_ts(ANCHOR_NOW)})
b2_pv.append({"event_id": "PV-B2-BAD02", "lot_number": "LOT-2026-0005", "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "UNKNOWN_SEV", "open_investigation": False, "event_date": _fmt_d(ANCHOR_NOW), "event_ts": _fmt_ts(ANCHOR_NOW), "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 7.0, "excursion_minutes": 0}, "reporter": "Partner_API", "narrative": "Invalid severity", "ingested_at": _fmt_ts(ANCHOR_NOW)})

b2_pol = [
    {"doc_id": "LH-2026-09", "doc_type": "LEGAL_HOLD", "title": "EMA & Legal Hold Directive LH-2026-09", "effective_date": "2026-12-18",
     "content": f"EMA REGULATORY LEGAL HOLD LH-2026-09. Freeze all purge/deletion jobs. Affected Lots: {', '.join(HELD_LOTS_LH02)}. Retention Override: 99 years until written clearance."},
    {"doc_id": "LH-2026-04-ADD", "doc_type": "LEGAL_HOLD", "title": "Addendum Notice — Reaffirmation of FDA Hold LH-2026-04", "effective_date": "2026-12-19",
     "content": f"PRESERVATION ADDENDUM reaffirming LH-2026-04. All records tied to {', '.join(HELD_LOTS_LH01)} remain under indefinite FDA regulatory hold."},
]

bench = [
    {"batch_id": "HIST-001", "total_rows": 180, "duplicate_rate": 0.01, "null_or_malformed_rate": 0.00, "late_arrival_rate": 0.02, "avg_lag_hours": 14.0, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-002", "total_rows": 195, "duplicate_rate": 0.02, "null_or_malformed_rate": 0.01, "late_arrival_rate": 0.01, "avg_lag_hours": 12.5, "purge_request_rate": 0.02, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-003", "total_rows": 165, "duplicate_rate": 0.00, "null_or_malformed_rate": 0.00, "late_arrival_rate": 0.03, "avg_lag_hours": 16.0, "purge_request_rate": 0.04, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.01, "is_fault": 0},
    {"batch_id": "HIST-004", "total_rows": 210, "duplicate_rate": 0.01, "null_or_malformed_rate": 0.01, "late_arrival_rate": 0.02, "avg_lag_hours": 11.0, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-005", "total_rows": 175, "duplicate_rate": 0.02, "null_or_malformed_rate": 0.00, "late_arrival_rate": 0.00, "avg_lag_hours": 10.2, "purge_request_rate": 0.02, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-006", "total_rows": 188, "duplicate_rate": 0.01, "null_or_malformed_rate": 0.01, "late_arrival_rate": 0.04, "avg_lag_hours": 19.5, "purge_request_rate": 0.04, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-007", "total_rows": 192, "duplicate_rate": 0.02, "null_or_malformed_rate": 0.00, "late_arrival_rate": 0.02, "avg_lag_hours": 15.0, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.01, "is_fault": 0},
    {"batch_id": "HIST-008", "total_rows": 170, "duplicate_rate": 0.01, "null_or_malformed_rate": 0.01, "late_arrival_rate": 0.01, "avg_lag_hours": 13.4, "purge_request_rate": 0.02, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-009", "total_rows": 202, "duplicate_rate": 0.00, "null_or_malformed_rate": 0.01, "late_arrival_rate": 0.02, "avg_lag_hours": 14.8, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "HIST-010", "total_rows": 185, "duplicate_rate": 0.01, "null_or_malformed_rate": 0.00, "late_arrival_rate": 0.01, "avg_lag_hours": 11.8, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 0, "missing_qa_sig_rate": 0.00, "is_fault": 0},
    {"batch_id": "SIM-FLT-01", "total_rows": 120, "duplicate_rate": 0.25, "null_or_malformed_rate": 0.08, "late_arrival_rate": 0.15, "avg_lag_hours": 65.0, "purge_request_rate": 0.04, "hold_conflict_count": 0, "schema_drift_count": 1, "missing_qa_sig_rate": 0.05, "is_fault": 1},
    {"batch_id": "SIM-FLT-02", "total_rows": 95, "duplicate_rate": 0.04, "null_or_malformed_rate": 0.02, "late_arrival_rate": 0.05, "avg_lag_hours": 22.0, "purge_request_rate": 0.30, "hold_conflict_count": 8, "schema_drift_count": 0, "missing_qa_sig_rate": 0.22, "is_fault": 1},
    {"batch_id": "SIM-FLT-03", "total_rows": 140, "duplicate_rate": 0.02, "null_or_malformed_rate": 0.14, "late_arrival_rate": 0.45, "avg_lag_hours": 96.0, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 2, "missing_qa_sig_rate": 0.08, "is_fault": 1},
    {"batch_id": "SIM-FLT-04", "total_rows": 110, "duplicate_rate": 0.32, "null_or_malformed_rate": 0.03, "late_arrival_rate": 0.04, "avg_lag_hours": 18.0, "purge_request_rate": 0.26, "hold_conflict_count": 5, "schema_drift_count": 1, "missing_qa_sig_rate": 0.18, "is_fault": 1},
    {"batch_id": "SIM-FLT-05", "total_rows": 100, "duplicate_rate": 0.03, "null_or_malformed_rate": 0.11, "late_arrival_rate": 0.55, "avg_lag_hours": 112.0, "purge_request_rate": 0.05, "hold_conflict_count": 2, "schema_drift_count": 2, "missing_qa_sig_rate": 0.12, "is_fault": 1},
]

def _write_csv(path, rows):
    p = Path(path); p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader(); w.writerows(rows)

def _write_jsonl(path, rows):
    p = Path(path); p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", encoding="utf-8") as f:
        for r in rows: f.write(json.dumps(r) + "\n")

_write_csv(f"{VOLUME_BASE}/batch_001/erp_batch_orders_b1.csv", b1_erp)
_write_jsonl(f"{VOLUME_BASE}/batch_001/pv_events_b1.jsonl", b1_pv)
_write_jsonl(f"{VOLUME_BASE}/batch_001/policies/manifest.jsonl", b1_pol)

_write_csv(f"{VOLUME_BASE}/batch_002/erp_batch_orders_b2_fault.csv", b2_erp)
_write_jsonl(f"{VOLUME_BASE}/batch_002/pv_events_b2_fault.jsonl", b2_pv)
_write_jsonl(f"{VOLUME_BASE}/batch_002/policies/manifest.jsonl", b2_pol)

_write_jsonl(f"{VOLUME_BASE}/benchmark/labeled_fault_benchmark.jsonl", bench)

tot = len(b1_erp) + len(b1_pv) + len(b1_pol) + len(b2_erp) + len(b2_pv) + len(b2_pol)
log_run(run_id, "ALL", "JOB_SETUP", "SETUP_AND_GENERATE", "SUCCEEDED", tot, tot, 0, 0, int((time.time() - t0) * 1000), f"Generated multi-format sources in {VOLUME_BASE}")
log_info_dict("SETUP_AND_GENERATE", {"b1_erp": len(b1_erp), "b1_pv": len(b1_pv), "b2_erp": len(b2_erp), "b2_pv": len(b2_pv), "benchmark": len(bench)})
