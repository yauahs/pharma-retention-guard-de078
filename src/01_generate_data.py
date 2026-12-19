"""Deterministic synthetic pharmaceuticals dataset & fault-injection generator.

Generates 3 realistic enterprise formats:
  1. Structured CSV:   ERP batch manufacturing & hospital distribution orders
  2. Semi-structured JSONL: Pharmacovigilance adverse event & cold-chain telemetry
  3. Unstructured TXT: Controlled SOP retention policies & FDA/Legal Hold notices

Supports two modes:
  - BATCH_001 (HAPPY_PATH): clean baseline records + active hold notice
  - BATCH_002 (FAULT_INJECT): schema drift (lot_number -> batch_lot_id + cold_chain_breach_flag),
                              duplicate batch replay, malformed rows, late-arriving PV events,
                              and a CRITICAL purge-vs-legal-hold collision.
"""

from __future__ import annotations

import csv
import json
import os
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

SEED = 78  # DE-078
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


def _fmt_date(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d")


def _fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_batch1_happy(rng: random.Random) -> Tuple[List[Dict], List[Dict], List[Dict]]:
    """Generate clean BATCH_001 ERP CSV rows, PV JSON events, and Policy/Hold TXT docs."""
    erp_rows: List[Dict] = []
    pv_events: List[Dict] = []
    policy_docs: List[Dict] = []

    # Distribute dates across ACTIVE, ARCHIVE_ELIGIBLE, and DELETE_ELIGIBLE windows
    for i in range(1, 181):
        ndc, drug_name, domain = rng.choice(PRODUCTS)
        cust_id, cust_name = rng.choice(CUSTOMERS)
        lot_num = f"LOT-{2018 + (i % 7)}-{i:04d}"

        if i <= 35:
            # Older lots whose 7-year retention past expiry is already met or imminent
            mfg = datetime(2016, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 320))
            exp = mfg + timedelta(days=365 * 2)
            lot_num = f"LOT-2019-{i:04d}"
            # Put a couple of these old lots directly inside held lists for dramatic realism
            if i == 12:
                lot_num = "LOT-2019-0042"
        elif i <= 95:
            # Archive-eligible (>3y past expiry, <7y past expiry)
            mfg = datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 360))
            exp = mfg + timedelta(days=365 * 2)
            lot_num = f"LOT-2024-{i:04d}"
        else:
            # Active recent lots
            mfg = datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 500))
            exp = mfg + timedelta(days=365 * 3)
            lot_num = f"LOT-2025-{i:04d}"

        if i in (5, 12, 19):
            lot_num = HELD_LOTS_LH01[(5, 12, 19).index(i)] if i != 12 else "LOT-2024-0012"
        if i == 24:
            lot_num = "LOT-2024-0024"
        if i == 31:
            lot_num = "LOT-2024-0031"
        if i == 8:
            lot_num = "LOT-2025-0008"

        qty = rng.randint(200, 5000)
        unit_price = round(rng.uniform(18.5, 420.0), 2)
        ship_date = mfg + timedelta(days=rng.randint(15, 90))
        ingest_ts = ANCHOR_NOW - timedelta(hours=24, minutes=rng.randint(0, 180))

        # Clean baseline: some old lots flagged purge_eligible for normal business review
        purge_req = i in (1, 2, 3, 4, 6, 7)

        erp_rows.append(
            {
                "record_id": f"ERP-B1-{i:05d}",
                "lot_number": lot_num,
                "ndc_code": ndc,
                "product_name": drug_name,
                "domain": domain,
                "customer_id": cust_id,
                "customer_name": cust_name,
                "manufacture_date": _fmt_date(mfg),
                "expiry_date": _fmt_date(exp),
                "shipment_date": _fmt_date(ship_date),
                "quantity_units": qty,
                "invoice_amount_usd": round(qty * unit_price, 2),
                "contract_status": "CLOSED" if exp < ANCHOR_NOW - timedelta(days=365) else "ACTIVE",
                "qa_signature_present": "true",
                "source_purge_request": "true" if purge_req else "false",
                "notes": (
                    "Routine hospital distribution shipment completed within GDP spec."
                    if i % 15 != 0
                    else "Minor carton label re-inspection logged; QA approved release."
                ),
                "event_ts": _fmt_ts(ingest_ts - timedelta(hours=rng.randint(1, 10))),
            }
        )

    # Pharmacovigilance & cold-chain events (JSONL)
    severities = ["LOW", "LOW", "MEDIUM", "MEDIUM", "HIGH", "CRITICAL"]
    event_types = ["ADVERSE_EVENT", "COLD_CHAIN_EXCURSION", "QUALITY_DEVIATION"]
    sample_lots = [r["lot_number"] for r in erp_rows[:90]]
    for j in range(1, 91):
        lot = sample_lots[j - 1]
        evt_type = rng.choice(event_types)
        sev = rng.choice(severities)
        is_open = sev in ("HIGH", "CRITICAL") and (j % 2 == 0)
        if lot in HELD_LOTS_LH01:
            evt_type = "ADVERSE_EVENT"
            sev = "CRITICAL"
            is_open = True
        evt_dt = ANCHOR_NOW - timedelta(hours=rng.randint(4, 30))
        ing_dt = ANCHOR_NOW - timedelta(hours=rng.randint(0, 3))
        pv_events.append(
            {
                "event_id": f"PV-B1-{j:05d}",
                "lot_number": lot,
                "domain": "PHARMACOVIGILANCE" if evt_type == "ADVERSE_EVENT" else "COLD_CHAIN_TELEMETRY",
                "event_type": evt_type,
                "severity": sev,
                "open_investigation": is_open,
                "event_date": _fmt_date(evt_dt),
                "event_ts": _fmt_ts(evt_dt),
                "sensor_metrics": {
                    "min_temp_c": round(rng.uniform(1.2, 3.0), 1),
                    "max_temp_c": round(rng.uniform(6.0, 14.2) if evt_type == "COLD_CHAIN_EXCURSION" else rng.uniform(3.5, 7.5), 1),
                    "excursion_minutes": rng.randint(25, 240) if evt_type == "COLD_CHAIN_EXCURSION" else 0,
                },
                "reporter": rng.choice(["MedWatch_Portal", "EU_EudraVigilance", "IoT_ColdHub_04", "Hospital_QA"]),
                "narrative": (
                    f"Patient safety review opened for {lot}; retain all associated manufacturing and shipment logs."
                    if is_open
                    else f"Standard {evt_type.lower().replace('_', ' ')} logged for {lot}; closed after QA verification."
                ),
                "ingested_at": _fmt_ts(ing_dt),
            }
        )

    # Controlled Policy Documents
    policy_docs.append(
        {
            "doc_id": "SOP-RET-2026-V1",
            "doc_type": "RETENTION_SOP",
            "title": "Global Pharmaceutical Data Retention & Archival Policy v1.4",
            "effective_date": "2026-01-15",
            "content": (
                "STANDARD OPERATING PROCEDURE SOP-RET-2026-V1\n"
                "Regulation: FDA 21 CFR Part 211, Part 11, Part 314.80, EU GMP Annex 11, ICH GCP E6(R2).\n"
                "1. ERP_BATCH_MANUFACTURING records must be retained for 7 years past product expiry_date. "
                "Eligible for cold archive after 3 years past expiry.\n"
                "2. PHARMACOVIGILANCE adverse event reports must be retained for 10 years past event_date. "
                "Eligible for cold archive after 5 years. Open investigations block ALL purge/delete actions.\n"
                "3. COLD_CHAIN_TELEMETRY logs must be retained for 5 years past event_date; archive after 2 years.\n"
                "4. CLINICAL_TRIAL_SUPPLY records must be retained for 15 years past expiry_date; archive after 5 years.\n"
                "5. All physical deletions require formal QA + Legal approval via controlled workflow. Silent deletion is prohibited."
            ),
        }
    )
    policy_docs.append(
        {
            "doc_id": "LH-2026-04",
            "doc_type": "LEGAL_HOLD",
            "title": "FDA Warning Letter & Preservation Hold Notice LH-2026-04",
            "effective_date": "2026-11-02",
            "content": (
                "URGENT LEGAL PRESERVATION NOTICE — DO NOT DELETE\n"
                "Hold ID: LH-2026-04 | Issuing Authority: FDA Office of Regulatory Affairs / Corporate Legal\n"
                "Scope: Immediate indefinite litigation and regulatory preservation hold on all batch, shipment, "
                "pharmacovigilance, and cold-chain telemetry records linked to the following product lots:\n"
                f"Affected Lots: {', '.join(HELD_LOTS_LH01)}\n"
                "Retention Override: 99 years (INDEFINITE until formal Legal release signed by Chief Compliance Officer).\n"
                "Any automated archival purge or deletion targeting these lots MUST be blocked and escalated as CRITICAL."
            ),
        }
    )
    return erp_rows, pv_events, policy_docs


def generate_batch2_fault(
    rng: random.Random, b1_erp: List[Dict], b1_pv: List[Dict]
) -> Tuple[List[Dict], List[Dict], List[Dict]]:
    """Generate BATCH_002 with realistic enterprise faults & schema evolution.

    NOTE: ERP schema evolves!
      - 'lot_number' is RENAMED to 'batch_lot_id'
      - 'cold_chain_breach_flag' column is ADDED
    """
    erp_b2: List[Dict] = []
    pv_b2: List[Dict] = []
    policy_b2: List[Dict] = []

    def _to_b2_schema(row: Dict, breach: str = "N") -> Dict:
        out = {}
        for k, v in row.items():
            if k == "lot_number":
                out["batch_lot_id"] = v
            else:
                out[k] = v
        out["cold_chain_breach_flag"] = breach
        return out

    # 1) 40 normal new BATCH_002 rows (with evolved schema!)
    for i in range(1, 41):
        ndc, drug_name, domain = rng.choice(PRODUCTS)
        cust_id, cust_name = rng.choice(CUSTOMERS)
        mfg = datetime(2025, 3, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 260))
        exp = mfg + timedelta(days=365 * 3)
        qty = rng.randint(150, 3500)
        unit_price = round(rng.uniform(22.0, 380.0), 2)
        breach = "Y" if i % 9 == 0 else "N"
        erp_b2.append(
            {
                "record_id": f"ERP-B2-{i:05d}",
                "batch_lot_id": f"LOT-2026-{i:04d}",
                "ndc_code": ndc,
                "product_name": drug_name,
                "domain": domain,
                "customer_id": cust_id,
                "customer_name": cust_name,
                "manufacture_date": _fmt_date(mfg),
                "expiry_date": _fmt_date(exp),
                "shipment_date": _fmt_date(mfg + timedelta(days=20)),
                "quantity_units": qty,
                "invoice_amount_usd": round(qty * unit_price, 2),
                "contract_status": "ACTIVE",
                "qa_signature_present": "true",
                "source_purge_request": "false",
                "notes": (
                    "Cold chain alarm observed in transit; quarantine sample retained."
                    if breach == "Y"
                    else "Normal Q4 2026 batch release and hospital delivery."
                ),
                "event_ts": _fmt_ts(ANCHOR_NOW - timedelta(hours=rng.randint(1, 6))),
                "cold_chain_breach_flag": breach,
            }
        )

    # 2) Duplicate replay: 18 rows exact-replayed from BATCH_001
    for r in b1_erp[40:58]:
        dup = _to_b2_schema(r, breach="N")
        dup["event_ts"] = _fmt_ts(ANCHOR_NOW - timedelta(hours=2))
        erp_b2.append(dup)

    # 3) CRITICAL FAULT: automated upstream cleanup script wrongly flags 12 HELD / OPEN-AE lots for purge!
    held_candidates = [
        r for r in b1_erp if r["lot_number"] in set(HELD_LOTS_LH01 + HELD_LOTS_LH02)
    ]
    for idx, r in enumerate(held_candidates):
        bad = _to_b2_schema(r, breach="Y" if idx % 2 == 0 else "N")
        bad["record_id"] = f"ERP-B2-PURGE-{idx + 1:03d}"
        bad["source_purge_request"] = "true"
        bad["qa_signature_present"] = "false"
        bad["notes"] = (
            f"Automated legacy cleanup job marked {r['lot_number']} for immediate purge (ticket AUTO-CLEAN-991). "
            "No legal-hold check executed by upstream ERP script."
        )
        bad["event_ts"] = _fmt_ts(ANCHOR_NOW - timedelta(minutes=45))
        erp_b2.append(bad)

    # Extra high-volume purge spike rows (non-held expired lots flagged in bulk -> triggers statistical spike!)
    for k in range(1, 16):
        r = b1_erp[k]
        spike = _to_b2_schema(r, breach="N")
        spike["record_id"] = f"ERP-B2-SPK-{k:03d}"
        spike["source_purge_request"] = "true"
        spike["notes"] = "Bulk automated purge candidate submitted by legacy ERP retention macro."
        spike["event_ts"] = _fmt_ts(ANCHOR_NOW - timedelta(minutes=30))
        erp_b2.append(spike)

    # 4) Malformed records (null keys, bad dates, inverted dates, negative qty/amount)
    malformed = [
        {
            "record_id": None,
            "batch_lot_id": "LOT-2026-BAD1",
            "ndc_code": "0069-0150-01",
            "product_name": "CardioVex 20mg Tablet",
            "domain": "ERP_BATCH_MANUFACTURING",
            "customer_id": "HOSP-US-101",
            "customer_name": "Mayo Regional Medical Center",
            "manufacture_date": "2025-05-01",
            "expiry_date": "2028-05-01",
            "shipment_date": "2025-05-12",
            "quantity_units": 500,
            "invoice_amount_usd": 12500.0,
            "contract_status": "ACTIVE",
            "qa_signature_present": "true",
            "source_purge_request": "false",
            "notes": "Malformed record: missing primary record_id.",
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "cold_chain_breach_flag": "N",
        },
        {
            "record_id": "ERP-B2-BAD02",
            "batch_lot_id": None,
            "ndc_code": "0071-0418-24",
            "product_name": "OncoShield 100mg Vial",
            "domain": "CLINICAL_TRIAL_SUPPLY",
            "customer_id": "CLIN-US-412",
            "customer_name": "Apex Oncology Trial Site 12",
            "manufacture_date": "2025-06-01",
            "expiry_date": "2028-06-01",
            "shipment_date": "2025-06-15",
            "quantity_units": 200,
            "invoice_amount_usd": 45000.0,
            "contract_status": "ACTIVE",
            "qa_signature_present": "true",
            "source_purge_request": "false",
            "notes": "Malformed record: missing batch lot identifier.",
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "cold_chain_breach_flag": "N",
        },
        {
            "record_id": "ERP-B2-BAD03",
            "batch_lot_id": "LOT-2026-BAD3",
            "ndc_code": "0009-7529-01",
            "product_name": "NeuroCalm 50mg Capsule",
            "domain": "ERP_BATCH_MANUFACTURING",
            "customer_id": "HOSP-US-204",
            "customer_name": "Johns Hopkins Pharmacy Hub",
            "manufacture_date": "2025-13-45",
            "expiry_date": "2027-01-10",
            "shipment_date": "2025-02-01",
            "quantity_units": 800,
            "invoice_amount_usd": 19200.0,
            "contract_status": "ACTIVE",
            "qa_signature_present": "true",
            "source_purge_request": "false",
            "notes": "Malformed record: impossible manufacture_date 2025-13-45.",
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "cold_chain_breach_flag": "N",
        },
        {
            "record_id": "ERP-B2-BAD04",
            "batch_lot_id": "LOT-2026-BAD4",
            "ndc_code": "0002-1433-80",
            "product_name": "ImmunoGuard 250mg Pen",
            "domain": "ERP_BATCH_MANUFACTURING",
            "customer_id": "DIST-EU-309",
            "customer_name": "EuroPharm Cold Distribution GmbH",
            "manufacture_date": "2026-08-01",
            "expiry_date": "2024-08-01",
            "shipment_date": "2026-08-10",
            "quantity_units": 300,
            "invoice_amount_usd": 52000.0,
            "contract_status": "ACTIVE",
            "qa_signature_present": "true",
            "source_purge_request": "false",
            "notes": "Malformed record: expiry_date earlier than manufacture_date.",
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "cold_chain_breach_flag": "N",
        },
        {
            "record_id": "ERP-B2-BAD05",
            "batch_lot_id": "LOT-2026-BAD5",
            "ndc_code": "0085-4321-10",
            "product_name": "CryoVax mRNA Dose",
            "domain": "CLINICAL_TRIAL_SUPPLY",
            "customer_id": "HOSP-IN-508",
            "customer_name": "Apollo Specialty Care Network",
            "manufacture_date": "2025-04-01",
            "expiry_date": "2027-04-01",
            "shipment_date": "2025-04-10",
            "quantity_units": -250,
            "invoice_amount_usd": -8400.0,
            "contract_status": "ACTIVE",
            "qa_signature_present": "false",
            "source_purge_request": "false",
            "notes": "Malformed record: negative quantity and invoice amount from upstream reversal bug.",
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "cold_chain_breach_flag": "Y",
        },
        {
            "record_id": "ERP-B2-BAD06",
            "batch_lot_id": "LOT-2026-BAD6",
            "ndc_code": None,
            "product_name": "CardioVex 20mg Tablet",
            "domain": "ERP_BATCH_MANUFACTURING",
            "customer_id": "HOSP-US-101",
            "customer_name": "Mayo Regional Medical Center",
            "manufacture_date": "2025-09-01",
            "expiry_date": "2028-09-01",
            "shipment_date": "2025-09-09",
            "quantity_units": 0,
            "invoice_amount_usd": 0.0,
            "contract_status": "ACTIVE",
            "qa_signature_present": "true",
            "source_purge_request": "false",
            "notes": "Malformed record: missing NDC code and zero quantity.",
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "cold_chain_breach_flag": "N",
        },
    ]
    erp_b2.extend(malformed)

    # PV Batch 2: late arrivals + duplicates + malformed + CRITICAL AE linked to held lots
    for i in range(1, 15):
        evt_dt = ANCHOR_NOW - timedelta(hours=rng.randint(72, 160))  # violates 48h SLA!
        pv_b2.append(
            {
                "event_id": f"PV-B2-LATE-{i:04d}",
                "lot_number": f"LOT-2026-{i:04d}" if i > 4 else HELD_LOTS_LH02[i - 1],
                "domain": "PHARMACOVIGILANCE" if i <= 6 else "COLD_CHAIN_TELEMETRY",
                "event_type": "ADVERSE_EVENT" if i <= 6 else "COLD_CHAIN_EXCURSION",
                "severity": "CRITICAL" if i <= 4 else rng.choice(["MEDIUM", "HIGH"]),
                "open_investigation": True if i <= 5 else False,
                "event_date": _fmt_date(evt_dt),
                "event_ts": _fmt_ts(evt_dt),
                "sensor_metrics": {
                    "min_temp_c": 1.8,
                    "max_temp_c": 15.6 if i > 6 else 6.1,
                    "excursion_minutes": 185 if i > 6 else 0,
                },
                "reporter": "FDA_MedWatch_DelayedFeed",
                "narrative": (
                    "URGENT delayed safety signal: patient hospitalization reported; linked batch MUST NOT be purged."
                    if i <= 4
                    else "Delayed partner telemetry file received past 48h SLA window."
                ),
                "ingested_at": _fmt_ts(ANCHOR_NOW),
            }
        )

    # Duplicate PV events replayed from B1
    for e in b1_pv[:10]:
        pv_b2.append(dict(e))

    # Malformed PV events
    pv_b2.append(
        {
            "event_id": "PV-B2-BAD01",
            "lot_number": None,
            "domain": "PHARMACOVIGILANCE",
            "event_type": "ADVERSE_EVENT",
            "severity": "HIGH",
            "open_investigation": True,
            "event_date": _fmt_date(ANCHOR_NOW),
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 7.0, "excursion_minutes": 0},
            "reporter": "Partner_API",
            "narrative": "Malformed safety event: missing lot_number linkage.",
            "ingested_at": _fmt_ts(ANCHOR_NOW),
        }
    )
    pv_b2.append(
        {
            "event_id": "PV-B2-BAD02",
            "lot_number": "LOT-2026-0005",
            "domain": "PHARMACOVIGILANCE",
            "event_type": "ADVERSE_EVENT",
            "severity": "UNKNOWN_SEV",
            "open_investigation": False,
            "event_date": _fmt_date(ANCHOR_NOW),
            "event_ts": _fmt_ts(ANCHOR_NOW),
            "sensor_metrics": {"min_temp_c": 2.0, "max_temp_c": 7.0, "excursion_minutes": 0},
            "reporter": "Partner_API",
            "narrative": "Malformed safety event: non-standard severity code UNKNOWN_SEV.",
            "ingested_at": _fmt_ts(ANCHOR_NOW),
        }
    )

    # New Legal Hold Notice + near-duplicate addendum (semantic similarity test!)
    policy_b2.append(
        {
            "doc_id": "LH-2026-09",
            "doc_type": "LEGAL_HOLD",
            "title": "EMA & Legal Hold Directive LH-2026-09 — Cold-Chain & Safety Cluster",
            "effective_date": "2026-12-18",
            "content": (
                "REGULATORY LEGAL HOLD DIRECTIVE — MANDATORY PRESERVATION\n"
                "Hold ID: LH-2026-09 | Authority: EMA Pharmacovigilance & Corporate Legal\n"
                "Scope: Freeze all archival purge and deletion jobs affecting the listed manufacturing lots "
                "pending investigation of cold-chain excursion and delayed serious adverse event reports.\n"
                f"Affected Lots: {', '.join(HELD_LOTS_LH02)}\n"
                "Retention Override: 99 years (INDEFINITE until written clearance from QA & General Counsel)."
            ),
        }
    )
    policy_b2.append(
        {
            "doc_id": "LH-2026-04-ADD",
            "doc_type": "LEGAL_HOLD",
            "title": "Addendum Notice — Reaffirmation of FDA Hold LH-2026-04",
            "effective_date": "2026-12-19",
            "content": (
                "LITIGATION PRESERVATION ADDENDUM — REAFFIRMING LH-2026-04\n"
                "Reminder: All manufacturing, distribution, and safety records tied to "
                f"{', '.join(HELD_LOTS_LH01)} remain under indefinite FDA regulatory hold. "
                "Automated cleanup jobs must skip these lots."
            ),
        }
    )

    return erp_b2, pv_b2, policy_b2


def generate_ml_benchmark() -> List[Dict]:
    """Labeled synthetic batch feature profiles for honest DS anomaly evaluation."""
    return [
        # Normal historical batches (label=0)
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
        # Historical injected/simulated fault batches (label=1)
        {"batch_id": "SIM-FLT-01", "total_rows": 120, "duplicate_rate": 0.25, "null_or_malformed_rate": 0.08, "late_arrival_rate": 0.15, "avg_lag_hours": 65.0, "purge_request_rate": 0.04, "hold_conflict_count": 0, "schema_drift_count": 1, "missing_qa_sig_rate": 0.05, "is_fault": 1},
        {"batch_id": "SIM-FLT-02", "total_rows": 95, "duplicate_rate": 0.04, "null_or_malformed_rate": 0.02, "late_arrival_rate": 0.05, "avg_lag_hours": 22.0, "purge_request_rate": 0.30, "hold_conflict_count": 8, "schema_drift_count": 0, "missing_qa_sig_rate": 0.22, "is_fault": 1},
        {"batch_id": "SIM-FLT-03", "total_rows": 140, "duplicate_rate": 0.02, "null_or_malformed_rate": 0.14, "late_arrival_rate": 0.45, "avg_lag_hours": 96.0, "purge_request_rate": 0.03, "hold_conflict_count": 0, "schema_drift_count": 2, "missing_qa_sig_rate": 0.08, "is_fault": 1},
        {"batch_id": "SIM-FLT-04", "total_rows": 110, "duplicate_rate": 0.32, "null_or_malformed_rate": 0.03, "late_arrival_rate": 0.04, "avg_lag_hours": 18.0, "purge_request_rate": 0.26, "hold_conflict_count": 5, "schema_drift_count": 1, "missing_qa_sig_rate": 0.18, "is_fault": 1},
        {"batch_id": "SIM-FLT-05", "total_rows": 100, "duplicate_rate": 0.03, "null_or_malformed_rate": 0.11, "late_arrival_rate": 0.55, "avg_lag_hours": 112.0, "purge_request_rate": 0.05, "hold_conflict_count": 2, "schema_drift_count": 2, "missing_qa_sig_rate": 0.12, "is_fault": 1},
    ]


def write_csv(path: Path, rows: List[Dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    fieldnames = list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_jsonl(path: Path, rows: List[Dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")


def write_policy_docs(base_dir: Path, docs: List[Dict]) -> None:
    base_dir.mkdir(parents=True, exist_ok=True)
    for d in docs:
        (base_dir / f"{d['doc_id']}.txt").write_text(d["content"], encoding="utf-8")
    write_jsonl(base_dir / "manifest.jsonl", docs)


def generate_all(output_dir: str = "data/landing") -> Dict[str, int]:
    """Generate both Batch 1 (happy path) and Batch 2 (fault inject) files."""
    rng = random.Random(SEED)
    out = Path(output_dir)

    b1_erp, b1_pv, b1_pol = generate_batch1_happy(rng)
    b2_erp, b2_pv, b2_pol = generate_batch2_fault(rng, b1_erp, b1_pv)
    benchmark = generate_ml_benchmark()

    write_csv(out / "batch_001" / "erp_batch_orders_b1.csv", b1_erp)
    write_jsonl(out / "batch_001" / "pv_events_b1.jsonl", b1_pv)
    write_policy_docs(out / "batch_001" / "policies", b1_pol)

    write_csv(out / "batch_002" / "erp_batch_orders_b2_fault.csv", b2_erp)
    write_jsonl(out / "batch_002" / "pv_events_b2_fault.jsonl", b2_pv)
    write_policy_docs(out / "batch_002" / "policies", b2_pol)

    write_jsonl(out / "benchmark" / "labeled_fault_benchmark.jsonl", benchmark)

    summary = {
        "b1_erp_rows": len(b1_erp),
        "b1_pv_events": len(b1_pv),
        "b1_policy_docs": len(b1_pol),
        "b2_erp_rows": len(b2_erp),
        "b2_pv_events": len(b2_pv),
        "b2_policy_docs": len(b2_pol),
        "ml_benchmark_batches": len(benchmark),
    }
    print(json.dumps({"status": "GENERATED", "output_dir": str(out), **summary}, indent=2))
    return summary


if __name__ == "__main__":
    target = os.environ.get(
        "LANDING_DIR",
        str(Path(__file__).resolve().parent.parent / "data" / "landing"),
    )
    generate_all(target)
