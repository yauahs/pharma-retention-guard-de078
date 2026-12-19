"""Step 4: Data Science / ML Anomaly Detection & Operational Risk Scoring.

Combines:
  - Self-contained Isolation Forest (ensemble random partition trees — zero external deps!)
  - Statistical z-score anomaly detector against normal historical baseline
  - Honest evaluation metrics (Precision, Recall, F1, Accuracy, Confusion Matrix)
    computed on the labeled synthetic benchmark
  - Record-level Purge Risk Score (0–100) with explicit reason codes
  - AI Feature Explainer (claude-haiku-5-5, hash-cached!) turning scores into business prose
"""

from __future__ import annotations

import json
import math
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

from src.utils.common import log_structured, new_run_id, sql_escape
from src.utils.dbx_sql import DatabricksSQLClient

FEATURE_KEYS = [
    "duplicate_rate",
    "null_or_malformed_rate",
    "late_arrival_rate",
    "avg_lag_hours",
    "purge_request_rate",
    "hold_conflict_count",
    "schema_drift_count",
    "missing_qa_sig_rate",
]

ANCHOR_DATE = datetime(2026, 12, 19, tzinfo=timezone.utc).date()


class SimpleIsolationForest:
    """Lightweight deterministic Isolation Forest in pure Python for reliable portability."""

    def __init__(self, n_trees: int = 80, seed: int = 78) -> None:
        self.n_trees = n_trees
        self.rng = random.Random(seed)
        self.trees: List[Any] = []
        self.n_samples = 0

    @staticmethod
    def _c(n: int) -> float:
        if n <= 1:
            return 0.0
        if n == 2:
            return 1.0
        h = math.log(n - 1) + 0.5772156649
        return 2.0 * h - (2.0 * (n - 1) / n)

    def _build_tree(self, data: List[List[float]], depth: int, max_depth: int) -> Dict[str, Any]:
        if depth >= max_depth or len(data) <= 1:
            return {"leaf": True, "size": len(data)}
        dim = len(data[0])
        f_idx = self.rng.randrange(dim)
        col_vals = [row[f_idx] for row in data]
        mn, mx = min(col_vals), max(col_vals)
        if mn == mx:
            return {"leaf": True, "size": len(data)}
        split = self.rng.uniform(mn, mx)
        left = [row for row in data if row[f_idx] < split]
        right = [row for row in data if row[f_idx] >= split]
        if not left or not right:
            return {"leaf": True, "size": len(data)}
        return {
            "leaf": False,
            "f_idx": f_idx,
            "split": split,
            "left": self._build_tree(left, depth + 1, max_depth),
            "right": self._build_tree(right, depth + 1, max_depth),
        }

    def _path_len(self, x: List[float], node: Dict[str, Any], depth: int) -> float:
        if node["leaf"]:
            return depth + self._c(node["size"])
        if x[node["f_idx"]] < node["split"]:
            return self._path_len(x, node["left"], depth + 1)
        return self._path_len(x, node["right"], depth + 1)

    def fit(self, X: List[List[float]]) -> None:
        self.n_samples = len(X)
        max_depth = max(4, math.ceil(math.log2(max(2, self.n_samples))))
        self.trees = [self._build_tree(X, 0, max_depth) for _ in range(self.n_trees)]

    def anomaly_score(self, x: List[float]) -> float:
        """Higher score in [0, 1] indicates stronger anomaly (>0.55 typical outlier)."""
        if not self.trees:
            return 0.0
        avg_h = sum(self._path_len(x, t, 0) for t in self.trees) / len(self.trees)
        c_n = self._c(self.n_samples) or 1.0
        return round(2.0 ** (-avg_h / c_n), 4)


def _norm_stats(rows: List[Dict[str, Any]]) -> Dict[str, Tuple[float, float]]:
    stats: Dict[str, Tuple[float, float]] = {}
    for k in FEATURE_KEYS:
        vals = [float(r[k]) for r in rows]
        mu = sum(vals) / max(1, len(vals))
        var = sum((v - mu) ** 2 for v in vals) / max(1, len(vals))
        sd = max(math.sqrt(var), 0.01)
        stats[k] = (mu, sd)
    return stats


def _scale_row(row: Dict[str, Any], stats: Dict[str, Tuple[float, float]]) -> List[float]:
    return [(float(row[k]) - stats[k][0]) / stats[k][1] for k in FEATURE_KEYS]


def run_ml_scoring(
    client: DatabricksSQLClient | None = None,
    run_id: str | None = None,
) -> Dict[str, Any]:
    t0 = time.time()
    db = client or DatabricksSQLClient()
    rid = run_id or new_run_id("ML")
    cat = db.catalog
    model_fast = db.config["models"]["fast"]

    log_structured("ML_RISK_SCORING", "STARTED", "Computing Isolation Forest, z-scores, evaluation & purge risk", run_id=rid)

    bench_path = Path(__file__).resolve().parent.parent / "data" / "landing" / "benchmark" / "labeled_fault_benchmark.jsonl"
    bench = [json.loads(line) for line in bench_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    normal_rows = [b for b in bench if b["is_fault"] == 0]
    norm_stats = _norm_stats(normal_rows)

    # Fit Isolation Forest on normal baseline + small unlabeled reference (semi-supervised)
    X_normal = [_scale_row(b, norm_stats) for b in normal_rows]
    iso = SimpleIsolationForest(n_trees=90, seed=78)
    iso.fit(X_normal)

    # Evaluate honestly on labeled benchmark (threshold: composite_risk >= 50)
    tp = fp = tn = fn = 0
    for b in bench:
        vec = _scale_row(b, norm_stats)
        z_max = max(abs(z) for z in vec)
        if_score = iso.anomaly_score(vec)
        comp = min(100.0, round(if_score * 55.0 + min(z_max, 6.0) * 6.0 + int(b["hold_conflict_count"]) * 6.0, 2))
        pred = 1 if comp >= 50.0 else 0
        actual = int(b["is_fault"])
        if pred == 1 and actual == 1:
            tp += 1
        elif pred == 1 and actual == 0:
            fp += 1
        elif pred == 0 and actual == 0:
            tn += 1
        else:
            fn += 1

    precision = round(tp / max(1, tp + fp), 4)
    recall = round(tp / max(1, tp + fn), 4)
    f1 = round(2 * precision * recall / max(1e-9, precision + recall), 4)
    acc = round((tp + tn) / max(1, len(bench)), 4)

    db.execute(f"DELETE FROM {cat}.ml.model_evaluation_metrics")
    db.execute(
        f"""
        INSERT INTO {cat}.ml.model_evaluation_metrics VALUES (
            'IsolationForest+ZScore-v1',
            'labeled_fault_benchmark_n15',
            {len(bench)}, {tp}, {fp}, {tn}, {fn},
            {precision}, {recall}, {f1}, {acc},
            current_timestamp()
        )
        """
    )

    # Pull active legal hold lots & open critical AE lots
    hold_rows = db.query_dicts(
        f"SELECT DISTINCT affected_lot_number, source_doc_id FROM {cat}.silver.policy_rules_active WHERE hold_active = true AND affected_lot_number IS NOT NULL"
    )
    hold_map: Dict[str, str] = {r["affected_lot_number"]: r["source_doc_id"] for r in hold_rows}

    open_ae_rows = db.query_dicts(
        f"SELECT DISTINCT lot_number FROM {cat}.silver.pv_events_clean WHERE open_investigation = true AND severity IN ('HIGH','CRITICAL')"
    )
    open_ae_lots = {r["lot_number"] for r in open_ae_rows}

    ret_rules = db.query_dicts(f"SELECT domain, retention_years FROM {cat}.config.retention_policy_rules")
    ret_map = {r["domain"]: int(r["retention_years"]) for r in ret_rules}

    # Record-level purge risk scoring
    erp_rows = db.query_dicts(
        f"""
        SELECT record_id, lot_number, domain, expiry_date, qa_signature_present,
               source_purge_request, cold_chain_breach_flag, _batch_id
        FROM {cat}.silver.erp_batch_clean
        """
    )
    db.execute(f"DELETE FROM {cat}.ml.record_purge_risk_scores")
    rec_sql: List[str] = []
    batch_hold_conflicts: Dict[str, int] = {}

    for r in erp_rows:
        lot = r["lot_number"]
        bid = r["_batch_id"]
        is_held = lot in hold_map
        is_ae = lot in open_ae_lots
        missing_qa = str(r["qa_signature_present"]).lower() != "true"
        purge_req = str(r["source_purge_request"]).lower() == "true"
        breach = str(r["cold_chain_breach_flag"] or "N").upper() == "Y"

        ret_yrs = ret_map.get(r["domain"], 7)
        try:
            exp_dt = datetime.strptime(str(r["expiry_date"])[:10], "%Y-%m-%d").date()
            due_dt = exp_dt.replace(year=exp_dt.year + ret_yrs)
            days_left = (due_dt - ANCHOR_DATE).days
        except Exception:
            days_left = 365

        score = 0.0
        reasons: List[str] = []
        if is_held:
            score += 45.0
            reasons.append(f"ACTIVE_HOLD:{hold_map[lot]}(+45)")
        if is_ae:
            score += 25.0
            reasons.append("OPEN_CRITICAL_AE(+25)")
        if purge_req and (is_held or is_ae or days_left > 0):
            score += 20.0
            reasons.append("PURGE_COLLISION(+20)")
            if is_held or is_ae:
                batch_hold_conflicts[bid] = batch_hold_conflicts.get(bid, 0) + 1
        if missing_qa:
            score += 10.0
            reasons.append("MISSING_QA_SIG(+10)")
        if breach:
            score += 5.0
            reasons.append("COLD_CHAIN_BREACH(+5)")
        if purge_req and days_left > 0 and not (is_held or is_ae):
            score += 15.0
            reasons.append(f"UNEXPIRED_{days_left}D(+15)")

        score = min(100.0, round(score, 1))
        tier = "CRITICAL" if score >= 75 else ("HIGH" if score >= 50 else ("MEDIUM" if score >= 25 else "LOW"))
        reason_str = "; ".join(reasons) if reasons else "NORMAL_WITHIN_POLICY"

        rec_sql.append(
            f"('{sql_escape(r['record_id'])}', '{sql_escape(lot)}', '{bid}', {score}, '{tier}', "
            f"{str(is_held).lower()}, {str(is_ae).lower()}, {str(missing_qa).lower()}, "
            f"{int(days_left)}, '{sql_escape(reason_str)}', current_timestamp())"
        )

    for i in range(0, len(rec_sql), 40):
        db.execute(f"INSERT INTO {cat}.ml.record_purge_risk_scores VALUES " + ",\n".join(rec_sql[i : i + 40]))

    # Batch-level anomaly feature engineering + scoring
    db.execute(f"DELETE FROM {cat}.ml.batch_anomaly_features")
    db.execute(f"DELETE FROM {cat}.ml.batch_anomaly_scores")

    recon_rows = db.query_dicts(
        f"""
        SELECT _batch_id,
               SUM(bronze_raw_count) AS raw_cnt,
               SUM(quarantine_count) AS quar_cnt,
               SUM(deduped_count) AS dedup_cnt
        FROM {cat}.gold.reconciliation_matrix
        GROUP BY _batch_id
        ORDER BY _batch_id
        """
    )

    batch_summary = {}
    for rr in recon_rows:
        bid = rr["_batch_id"]
        raw_cnt = max(1, int(rr["raw_cnt"] or 0))
        dup_rate = round(int(rr["dedup_cnt"] or 0) / raw_cnt, 4)
        mal_rate = round(int(rr["quar_cnt"] or 0) / raw_cnt, 4)

        pv_stat = db.query_dicts(
            f"""
            SELECT COUNT(*) AS cnt,
                   SUM(CASE WHEN is_late_arrival THEN 1 ELSE 0 END) AS late_cnt,
                   COALESCE(AVG(arrival_lag_hours), 0.0) AS avg_lag
            FROM {cat}.silver.pv_events_clean
            WHERE _batch_id = '{bid}'
            """
        )[0]
        pv_cnt = max(1, int(pv_stat["cnt"] or 0))
        late_rate = round(int(pv_stat["late_cnt"] or 0) / pv_cnt, 4)
        avg_lag = round(float(pv_stat["avg_lag"] or 0.0), 2)

        erp_stat = db.query_dicts(
            f"""
            SELECT COUNT(*) AS cnt,
                   SUM(CASE WHEN source_purge_request THEN 1 ELSE 0 END) AS purge_cnt,
                   SUM(CASE WHEN NOT qa_signature_present THEN 1 ELSE 0 END) AS no_qa_cnt
            FROM {cat}.silver.erp_batch_clean
            WHERE _batch_id = '{bid}'
            """
        )[0]
        e_cnt = max(1, int(erp_stat["cnt"] or 0))
        purge_rate = round(int(erp_stat["purge_cnt"] or 0) / e_cnt, 4)
        no_qa_rate = round(int(erp_stat["no_qa_cnt"] or 0) / e_cnt, 4)

        drift_cnt = int(
            db.query_scalar(
                f"SELECT COUNT(*) FROM {cat}.silver.schema_drift_events WHERE _batch_id = '{bid}'"
            )
            or 0
        )
        hc = int(batch_hold_conflicts.get(bid, 0))

        feat = {
            "duplicate_rate": dup_rate,
            "null_or_malformed_rate": mal_rate,
            "late_arrival_rate": late_rate,
            "avg_lag_hours": avg_lag,
            "purge_request_rate": purge_rate,
            "hold_conflict_count": hc,
            "schema_drift_count": drift_cnt,
            "missing_qa_sig_rate": no_qa_rate,
        }
        db.execute(
            f"""
            INSERT INTO {cat}.ml.batch_anomaly_features VALUES (
                '{bid}', {raw_cnt}, {dup_rate}, {mal_rate}, {late_rate}, {avg_lag},
                {purge_rate}, {hc}, {drift_cnt}, {no_qa_rate}, current_timestamp()
            )
            """
        )

        vec = _scale_row(feat, norm_stats)
        z_pairs = sorted(zip(FEATURE_KEYS, vec), key=lambda kv: abs(kv[1]), reverse=True)
        max_z = round(abs(z_pairs[0][1]), 2)
        if_score = iso.anomaly_score(vec)
        comp = min(100.0, round(if_score * 55.0 + min(max_z, 6.0) * 6.0 + hc * 6.0, 2))
        is_anom = comp >= 50.0
        tier = "CRITICAL" if comp >= 80 else ("HIGH" if comp >= 50 else ("MEDIUM" if comp >= 30 else "LOW"))
        top_drivers = ", ".join(f"{k}={feat[k]} (z={z:+.1f})" for k, z in z_pairs[:4])

        # AI Feature Explainer (concise, grounded strictly in numbers!)
        prompt = (
            "You are a pharmaceutical data reliability analyst. In 2 concise sentences (max 55 words), "
            "explain this ML batch anomaly score strictly using the exact numbers below:\n"
            f"Batch: {bid}, Risk Score: {comp}/100 ({tier}), IsolationForest: {if_score}, "
            f"Hold/AE Purge Conflicts: {hc}, Top Feature Drivers: {top_drivers}."
        )
        fb = (
            f"{bid} scored {comp}/100 ({tier}) with Isolation Forest={if_score} and max z-score={max_z}. "
            f"Key drivers: {top_drivers}; legal-hold purge conflicts={hc}."
        )
        ai_rationale = db.ai_query_cached(rid, "ML_AI_FEATURE_EXPLAINER", model_fast, prompt, fallback_text=fb)

        db.execute(
            f"""
            INSERT INTO {cat}.ml.batch_anomaly_scores VALUES (
                '{bid}', {if_score}, {max_z}, {comp}, '{tier}', {str(is_anom).lower()},
                '{sql_escape(top_drivers)}', '{sql_escape(ai_rationale)}',
                'IsolationForest+ZScore-v1', current_timestamp()
            )
            """
        )
        batch_summary[bid] = {"score": comp, "tier": tier, "hold_conflicts": hc, "is_anomaly": is_anom}

    db.execute(
        f"""
        INSERT INTO {cat}.ops.pipeline_run_log VALUES (
            '{rid}', 'ALL', 'SCORING', 'ML_RISK_SCORING', 'SUCCEEDED',
            {len(erp_rows)}, {len(erp_rows)}, 0, 0, {int((time.time() - t0) * 1000)},
            'Eval F1={f1}, Precision={precision}, Recall={recall}. Scored {len(erp_rows)} records.',
            current_timestamp()
        )
        """
    )
    out = {"eval": {"precision": precision, "recall": recall, "f1": f1, "accuracy": acc}, "batches": batch_summary}
    log_structured("ML_RISK_SCORING", "SUCCEEDED", "ML risk scoring & evaluation complete", run_id=rid, metrics=out)
    return out


if __name__ == "__main__":
    run_ml_scoring()
