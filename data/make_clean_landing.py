"""Create clean, human-readable 10-record landing files (no generation inside pipeline notebooks!)."""

import csv, json
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent / "data" / "landing_clean"

# --- ERP Batch Orders: 10 rows exact (5 in BATCH_001 Happy Path, 5 in BATCH_002 Fault Inject) ---
erp_b1 = [
    {"record_id": "ERP-001", "lot_number": "LOT-2025-0101", "ndc_code": "0069-0150-01", "product_name": "CardioVex 20mg Tablet", "domain": "ERP_BATCH_MANUFACTURING", "customer_id": "HOSP-US-101", "customer_name": "Mayo Regional Medical Center", "manufacture_date": "2025-01-10", "expiry_date": "2028-01-10", "shipment_date": "2025-02-01", "quantity_units": 1200, "invoice_amount_usd": 48000.00, "contract_status": "ACTIVE", "qa_signature_present": "true", "source_purge_request": "false", "notes": "Routine hospital shipment.", "event_ts": "2026-12-18T08:00:00Z"},
    {"record_id": "ERP-002", "lot_number": "LOT-2021-0102", "ndc_code": "0009-7529-01", "product_name": "NeuroCalm 50mg Capsule", "domain": "ERP_BATCH_MANUFACTURING", "customer_id": "HOSP-US-204", "customer_name": "Johns Hopkins Pharmacy Hub", "manufacture_date": "2020-02-15", "expiry_date": "2022-02-15", "shipment_date": "2020-03-10", "quantity_units": 850, "invoice_amount_usd": 31450.00, "contract_status": "CLOSED", "qa_signature_present": "true", "source_purge_request": "false", "notes": "Past 3y hot window; eligible for cold archive.", "event_ts": "2026-12-18T08:10:00Z"},
    {"record_id": "ERP-003", "lot_number": "LOT-2016-0103", "ndc_code": "0002-1433-80", "product_name": "ImmunoGuard 250mg Pen", "domain": "ERP_BATCH_MANUFACTURING", "customer_id": "DIST-EU-309", "customer_name": "EuroPharm Cold Distribution", "manufacture_date": "2015-05-01", "expiry_date": "2017-05-01", "shipment_date": "2015-05-20", "quantity_units": 600, "invoice_amount_usd": 54000.00, "contract_status": "CLOSED", "qa_signature_present": "true", "source_purge_request": "false", "notes": "Past 7y retention; ready for human delete review.", "event_ts": "2026-12-18T08:20:00Z"},
    {"record_id": "ERP-004", "lot_number": "LOT-2024-0012", "ndc_code": "0071-0418-24", "product_name": "OncoShield 100mg Vial", "domain": "CLINICAL_TRIAL_SUPPLY", "customer_id": "CLIN-US-412", "customer_name": "Apex Oncology Trial Site 12", "manufacture_date": "2023-03-01", "expiry_date": "2026-03-01", "shipment_date": "2023-03-25", "quantity_units": 300, "invoice_amount_usd": 96000.00, "contract_status": "ACTIVE", "qa_signature_present": "true", "source_purge_request": "false", "notes": "FDA Hold LH-2026-04 lot; keep locked.", "event_ts": "2026-12-18T08:30:00Z"},
    {"record_id": "ERP-005", "lot_number": "LOT-2025-0105", "ndc_code": "0085-4321-10", "product_name": "CryoVax mRNA Dose", "domain": "CLINICAL_TRIAL_SUPPLY", "customer_id": "HOSP-IN-508", "customer_name": "Apollo Specialty Care", "manufacture_date": "2025-04-01", "expiry_date": "2028-04-01", "shipment_date": "2025-04-15", "quantity_units": 1500, "invoice_amount_usd": 112500.00, "contract_status": "ACTIVE", "qa_signature_present": "true", "source_purge_request": "false", "notes": "Routine clinical trial shipment.", "event_ts": "2026-12-18T08:40:00Z"},
]

# BATCH_002: Schema evolves! 'lot_number' renamed to 'batch_lot_id' + 'cold_chain_breach_flag' added
erp_b2 = [
    {"record_id": "ERP-006", "batch_lot_id": "LOT-2024-0012", "ndc_code": "0071-0418-24", "product_name": "OncoShield 100mg Vial", "domain": "CLINICAL_TRIAL_SUPPLY", "customer_id": "CLIN-US-412", "customer_name": "Apex Oncology Trial Site 12", "manufacture_date": "2023-06-01", "expiry_date": "2026-06-01", "shipment_date": "2023-06-20", "quantity_units": 250, "invoice_amount_usd": 80000.00, "contract_status": "ACTIVE", "qa_signature_present": "false", "source_purge_request": "true", "notes": "Legacy cleanup requested purge on FDA-held lot.", "event_ts": "2026-12-19T08:00:00Z", "cold_chain_breach_flag": "Y"},
    {"record_id": "ERP-007", "batch_lot_id": "LOT-2024-0024", "ndc_code": "0069-0150-01", "product_name": "CardioVex 20mg Tablet", "domain": "ERP_BATCH_MANUFACTURING", "customer_id": "HOSP-US-101", "customer_name": "Mayo Regional Medical Center", "manufacture_date": "2022-09-01", "expiry_date": "2025-09-01", "shipment_date": "2022-09-18", "quantity_units": 900, "invoice_amount_usd": 36000.00, "contract_status": "ACTIVE", "qa_signature_present": "false", "source_purge_request": "true", "notes": "Legacy cleanup requested purge on EMA-held open-AE lot.", "event_ts": "2026-12-19T08:05:00Z", "cold_chain_breach_flag": "N"},
    {"record_id": "ERP-005", "batch_lot_id": "LOT-2025-0105", "ndc_code": "0085-4321-10", "product_name": "CryoVax mRNA Dose", "domain": "CLINICAL_TRIAL_SUPPLY", "customer_id": "HOSP-IN-508", "customer_name": "Apollo Specialty Care", "manufacture_date": "2025-04-01", "expiry_date": "2028-04-01", "shipment_date": "2025-04-15", "quantity_units": 1500, "invoice_amount_usd": 112500.00, "contract_status": "ACTIVE", "qa_signature_present": "true", "source_purge_request": "false", "notes": "Duplicate replay from BATCH_001.", "event_ts": "2026-12-19T08:10:00Z", "cold_chain_breach_flag": "N"},
    {"record_id": "ERP-008", "batch_lot_id": "LOT-2026-BAD1", "ndc_code": "0009-7529-01", "product_name": "NeuroCalm 50mg Capsule", "domain": "ERP_BATCH_MANUFACTURING", "customer_id": "HOSP-US-204", "customer_name": "Johns Hopkins Pharmacy Hub", "manufacture_date": "2026-08-01", "expiry_date": "2024-08-01", "shipment_date": "2026-08-10", "quantity_units": 400, "invoice_amount_usd": 14800.00, "contract_status": "ACTIVE", "qa_signature_present": "true", "source_purge_request": "false", "notes": "Malformed: expiry earlier than manufacture date.", "event_ts": "2026-12-19T08:15:00Z", "cold_chain_breach_flag": "N"},
    {"record_id": "ERP-009", "batch_lot_id": "LOT-2026-BAD2", "ndc_code": "0002-1433-80", "product_name": "ImmunoGuard 250mg Pen", "domain": "ERP_BATCH_MANUFACTURING", "customer_id": "DIST-EU-309", "customer_name": "EuroPharm Cold Distribution", "manufacture_date": "2025-05-01", "expiry_date": "2027-05-01", "shipment_date": "2025-05-12", "quantity_units": -250, "invoice_amount_usd": -9500.00, "contract_status": "ACTIVE", "qa_signature_present": "false", "source_purge_request": "false", "notes": "Malformed: negative quantity and invoice amount.", "event_ts": "2026-12-19T08:20:00Z", "cold_chain_breach_flag": "Y"},
]

# --- PV Safety & Cold Chain Events: 10 rows exact (5 in BATCH_001, 5 in BATCH_002) ---
pv_b1 = [
    {"event_id": "PV-001", "lot_number": "LOT-2025-0101", "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "LOW", "open_investigation": False, "event_date": "2026-12-18", "event_ts": "2026-12-18T06:00:00Z", "sensor_metrics": {"min_temp_c": 2.1, "max_temp_c": 5.8, "excursion_minutes": 0}, "reporter": "Hospital_QA", "narrative": "Mild dizziness logged and closed.", "ingested_at": "2026-12-18T09:00:00Z"},
    {"event_id": "PV-002", "lot_number": "LOT-2021-0102", "domain": "COLD_CHAIN_TELEMETRY", "event_type": "COLD_CHAIN_EXCURSION", "severity": "MEDIUM", "open_investigation": False, "event_date": "2026-12-18", "event_ts": "2026-12-18T04:00:00Z", "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 9.4, "excursion_minutes": 35}, "reporter": "IoT_ColdHub_04", "narrative": "Minor transit excursion resolved.", "ingested_at": "2026-12-18T09:00:00Z"},
    {"event_id": "PV-003", "lot_number": "LOT-2025-0105", "domain": "PHARMACOVIGILANCE", "event_type": "QUALITY_DEVIATION", "severity": "LOW", "open_investigation": False, "event_date": "2026-12-18", "event_ts": "2026-12-18T05:00:00Z", "sensor_metrics": {"min_temp_c": 2.2, "max_temp_c": 6.0, "excursion_minutes": 0}, "reporter": "Hospital_QA", "narrative": "Outer carton scuff inspected and released.", "ingested_at": "2026-12-18T09:00:00Z"},
    {"event_id": "PV-004", "lot_number": "LOT-2024-0012", "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "CRITICAL", "open_investigation": True, "event_date": "2026-12-18", "event_ts": "2026-12-18T07:00:00Z", "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 6.2, "excursion_minutes": 0}, "reporter": "MedWatch_Portal", "narrative": "Open serious adverse event for LOT-2024-0012; retain all logs.", "ingested_at": "2026-12-18T09:00:00Z"},
    {"event_id": "PV-005", "lot_number": "LOT-2024-0024", "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "HIGH", "open_investigation": True, "event_date": "2026-12-18", "event_ts": "2026-12-18T07:30:00Z", "sensor_metrics": {"min_temp_c": 2.1, "max_temp_c": 6.5, "excursion_minutes": 0}, "reporter": "EU_EudraVigilance", "narrative": "Open safety review for LOT-2024-0024; block any deletion.", "ingested_at": "2026-12-18T09:00:00Z"},
]

pv_b2 = [
    {"event_id": "PV-006", "lot_number": "LOT-2024-0012", "domain": "COLD_CHAIN_TELEMETRY", "event_type": "COLD_CHAIN_EXCURSION", "severity": "CRITICAL", "open_investigation": True, "event_date": "2026-12-14", "event_ts": "2026-12-14T08:00:00Z", "sensor_metrics": {"min_temp_c": 1.8, "max_temp_c": 14.8, "excursion_minutes": 190}, "reporter": "FDA_MedWatch_Delayed", "narrative": "Delayed cold-chain breach (121h late) linked to held lot.", "ingested_at": "2026-12-19T09:00:00Z"},
    {"event_id": "PV-007", "lot_number": "LOT-2025-0101", "domain": "COLD_CHAIN_TELEMETRY", "event_type": "COLD_CHAIN_EXCURSION", "severity": "MEDIUM", "open_investigation": False, "event_date": "2026-12-16", "event_ts": "2026-12-16T06:00:00Z", "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 10.5, "excursion_minutes": 70}, "reporter": "Partner_Telemetry", "narrative": "Delayed partner alert (75h late past 48h SLA).", "ingested_at": "2026-12-19T09:00:00Z"},
    {"event_id": "PV-001", "lot_number": "LOT-2025-0101", "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "LOW", "open_investigation": False, "event_date": "2026-12-18", "event_ts": "2026-12-18T06:00:00Z", "sensor_metrics": {"min_temp_c": 2.1, "max_temp_c": 5.8, "excursion_minutes": 0}, "reporter": "Hospital_QA", "narrative": "Duplicate replay of PV-001.", "ingested_at": "2026-12-19T09:00:00Z"},
    {"event_id": "PV-008", "lot_number": None, "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "HIGH", "open_investigation": True, "event_date": "2026-12-19", "event_ts": "2026-12-19T08:00:00Z", "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 6.0, "excursion_minutes": 0}, "reporter": "Partner_API", "narrative": "Malformed: missing lot_number.", "ingested_at": "2026-12-19T09:00:00Z"},
    {"event_id": "PV-009", "lot_number": "LOT-2025-0105", "domain": "PHARMACOVIGILANCE", "event_type": "ADVERSE_EVENT", "severity": "UNKNOWN_SEV", "open_investigation": False, "event_date": "2026-12-19", "event_ts": "2026-12-19T08:30:00Z", "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 6.0, "excursion_minutes": 0}, "reporter": "Partner_API", "narrative": "Malformed: invalid severity taxonomy.", "ingested_at": "2026-12-19T09:00:00Z"},
]

# --- Policy & Legal Hold Docs: 4 crisp docs ---
pol_b1 = [
    {"doc_id": "SOP-RET-2026-V1", "doc_type": "RETENTION_SOP", "title": "Global Pharmaceutical Data Retention & Archival Policy v1.4", "effective_date": "2026-01-15", "content": "SOP-RET-2026-V1: ERP_BATCH_MANUFACTURING keep 7 years past expiry (archive after 3y). PHARMACOVIGILANCE keep 10 years (archive 5y). COLD_CHAIN_TELEMETRY keep 5 years (archive 2y). CLINICAL_TRIAL_SUPPLY keep 15 years (archive 5y). Physical deletion requires dual QA + Legal sign-off."},
    {"doc_id": "LH-2026-04", "doc_type": "LEGAL_HOLD", "title": "FDA Preservation Hold Notice LH-2026-04", "effective_date": "2026-11-02", "content": "URGENT LEGAL HOLD LH-2026-04 (FDA ORA). Affected Lots: LOT-2024-0012. Retention Override: 99 years (indefinite until Legal release). Block all purge and deletion jobs."},
]
pol_b2 = [
    {"doc_id": "LH-2026-09", "doc_type": "LEGAL_HOLD", "title": "EMA Legal Hold Directive LH-2026-09", "effective_date": "2026-12-18", "content": "EMA REGULATORY LEGAL HOLD LH-2026-09. Affected Lots: LOT-2024-0024. Freeze all purge and deletion jobs pending serious adverse event review. Retention Override: 99 years."},
    {"doc_id": "LH-2026-04-ADD", "doc_type": "LEGAL_HOLD", "title": "Addendum Reaffirming FDA Hold LH-2026-04", "effective_date": "2026-12-19", "content": "PRESERVATION ADDENDUM reaffirming LH-2026-04. All manufacturing and safety records for LOT-2024-0012 remain under indefinite FDA legal hold."},
]

def w_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)

def w_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for r in rows: f.write(json.dumps(r) + "\n")

w_csv(BASE / "erp_batch" / "BATCH_001_erp_happy.csv", erp_b1)
w_csv(BASE / "erp_batch" / "BATCH_002_erp_fault.csv", erp_b2)
w_jsonl(BASE / "pv_events" / "BATCH_001_pv_happy.jsonl", pv_b1)
w_jsonl(BASE / "pv_events" / "BATCH_002_pv_fault.jsonl", pv_b2)
w_jsonl(BASE / "policies" / "BATCH_001_policies.jsonl", pol_b1)
w_jsonl(BASE / "policies" / "BATCH_002_holds.jsonl", pol_b2)
print("CREATED_CLEAN_10_ROW_LANDING_FILES", BASE)
