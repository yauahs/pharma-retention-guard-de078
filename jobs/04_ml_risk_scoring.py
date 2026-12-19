# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 4: ML / Data Science — Isolation Forest, Z-Score, Benchmark Evaluation & Purge Risk
# MAGIC Scores every batch and every record, evaluates Precision / Recall / F1 on the labeled benchmark, and generates grounded AI explanations via cached `claude-haiku-5-5`.

# COMMAND ----------

# MAGIC %run ./_common_dbx

# COMMAND ----------

FEATURE_KEYS = [
    "duplicate_rate", "null_or_malformed_rate", "late_arrival_rate", "avg_lag_hours",
    "purge_request_rate", "hold_conflict_count", "schema_drift_count", "missing_qa_sig_rate",
]
ANCHOR_DATE = datetime(2026, 12, 19, tzinfo=timezone.utc).date()

class SimpleIsolationForest:
    def __init__(self, n_trees=90, seed=78):
        self.n_trees, self.rng, self.trees, self.n = n_trees, random.Random(seed), [], 0
    @staticmethod
    def _c(n):
        return 0.0 if n <= 1 else (1.0 if n == 2 else 2.0 * (math.log(n - 1) + 0.5772156649) - 2.0 * (n - 1) / n)
    def _build(self, data, d, md):
        if d >= md or len(data) <= 1: return {"leaf": True, "size": len(data)}
        fi = self.rng.randrange(len(data[0]))
        vals = [r[fi] for r in data]; mn, mx = min(vals), max(vals)
        if mn == mx: return {"leaf": True, "size": len(data)}
        sp = self.rng.uniform(mn, mx)
        lt, rt = [r for r in data if r[fi] < sp], [r for r in data if r[fi] >= sp]
        if not lt or not rt: return {"leaf": True, "size": len(data)}
        return {"leaf": False, "fi": fi, "sp": sp, "lt": self._build(lt, d+1, md), "rt": self._build(rt, d+1, md)}
    def _pl(self, x, node, d):
        return d + self._c(node["size"]) if node["leaf"] else self._pl(x, node["lt"] if x[node["fi"]] < node["sp"] else node["rt"], d+1)
    def fit(self, X):
        self.n = len(X); md = max(4, math.ceil(math.log2(max(2, self.n))))
        self.trees = [self._build(X, 0, md) for _ in range(self.n_trees)]
    def score(self, x):
        avg = sum(self._pl(x, t, 0) for t in self.trees) / max(1, len(self.trees))
        return round(2.0 ** (-avg / (self._c(self.n) or 1.0)), 4)

t0 = time.time()
run_id = new_run_id("ML")
bench = [json.loads(l) for l in Path(f"{VOLUME_BASE}/benchmark/labeled_fault_benchmark.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
norms = [b for b in bench if b["is_fault"] == 0]
nstats = {}
for k in FEATURE_KEYS:
    vs = [float(r[k]) for r in norms]
    mu = sum(vs) / len(vs)
    sd = max(math.sqrt(sum((v - mu) ** 2 for v in vs) / len(vs)), 0.01)
    nstats[k] = (mu, sd)
_sc = lambda row: [(float(row[k]) - nstats[k][0]) / nstats[k][1] for k in FEATURE_KEYS]

iso = SimpleIsolationForest(90, 78); iso.fit([_sc(b) for b in norms])
tp = fp = tn = fn = 0
for b in bench:
    v = _sc(b); zm = max(abs(z) for z in v); ifs = iso.score(v)
    comp = min(100.0, round(ifs * 55.0 + min(zm, 6.0) * 6.0 + int(b["hold_conflict_count"]) * 6.0, 2))
    pred, act = (1 if comp >= 50.0 else 0), int(b["is_fault"])
    if pred == 1 and act == 1: tp += 1
    elif pred == 1 and act == 0: fp += 1
    elif pred == 0 and act == 0: tn += 1
    else: fn += 1
prec = round(tp / max(1, tp + fp), 4)
rec = round(tp / max(1, tp + fn), 4)
f1 = round(2 * prec * rec / max(1e-9, prec + rec), 4)
acc = round((tp + tn) / len(bench), 4)

spark.sql(f"DELETE FROM {CATALOG}.ml.model_evaluation_metrics")
spark.sql(f"INSERT INTO {CATALOG}.ml.model_evaluation_metrics VALUES ('IsolationForest+ZScore-v1', 'labeled_fault_benchmark_n15', {len(bench)}, {tp}, {fp}, {tn}, {fn}, {prec}, {rec}, {f1}, {acc}, current_timestamp())")

hold_map = {r["affected_lot_number"]: r["source_doc_id"] for r in query_dicts(f"SELECT DISTINCT affected_lot_number, source_doc_id FROM {CATALOG}.silver.policy_rules_active WHERE hold_active = true AND affected_lot_number IS NOT NULL")}
ae_lots = {r["lot_number"] for r in query_dicts(f"SELECT DISTINCT lot_number FROM {CATALOG}.silver.pv_events_clean WHERE open_investigation = true AND severity IN ('HIGH','CRITICAL')")}
ret_map = {r["domain"]: int(r["retention_years"]) for r in query_dicts(f"SELECT domain, retention_years FROM {CATALOG}.config.retention_policy_rules")}
erp_rows = query_dicts(f"SELECT record_id, lot_number, domain, expiry_date, qa_signature_present, source_purge_request, cold_chain_breach_flag, _batch_id FROM {CATALOG}.silver.erp_batch_clean")

spark.sql(f"DELETE FROM {CATALOG}.ml.record_purge_risk_scores")
rvals, bhc = [], {}
for r in erp_rows:
    lot, bid = r["lot_number"], r["_batch_id"]
    ih, ia, mqa, pr, br = (lot in hold_map), (lot in ae_lots), (not bool(r["qa_signature_present"])), bool(r["source_purge_request"]), (str(r["cold_chain_breach_flag"] or "N").upper() == "Y")
    exp_d = r["expiry_date"] if hasattr(r["expiry_date"], "year") else datetime.strptime(str(r["expiry_date"])[:10], "%Y-%m-%d").date()
    dleft = (exp_d.replace(year=exp_d.year + ret_map.get(r["domain"], 7)) - ANCHOR_DATE).days
    sc, rs = 0.0, []
    if ih: sc += 45; rs.append(f"ACTIVE_HOLD:{hold_map[lot]}(+45)")
    if ia: sc += 25; rs.append("OPEN_CRITICAL_AE(+25)")
    if pr and (ih or ia or dleft > 0):
        sc += 20; rs.append("PURGE_COLLISION(+20)")
        if ih or ia: bhc[bid] = bhc.get(bid, 0) + 1
    if mqa: sc += 10; rs.append("MISSING_QA_SIG(+10)")
    if br: sc += 5; rs.append("COLD_CHAIN_BREACH(+5)")
    if pr and dleft > 0 and not (ih or ia): sc += 15; rs.append(f"UNEXPIRED_{dleft}D(+15)")
    sc = min(100.0, round(sc, 1))
    tier = "CRITICAL" if sc >= 75 else ("HIGH" if sc >= 50 else ("MEDIUM" if sc >= 25 else "LOW"))
    rvals.append(f"('{sql_esc(r['record_id'])}', '{sql_esc(lot)}', '{bid}', {sc}, '{tier}', {str(ih).lower()}, {str(ia).lower()}, {str(mqa).lower()}, {dleft}, '{sql_esc('; '.join(rs) or 'NORMAL_WITHIN_POLICY')}', current_timestamp())")
for i in range(0, len(rvals), 50): spark.sql(f"INSERT INTO {CATALOG}.ml.record_purge_risk_scores VALUES " + ",".join(rvals[i:i+50]))

spark.sql(f"DELETE FROM {CATALOG}.ml.batch_anomaly_features")
spark.sql(f"DELETE FROM {CATALOG}.ml.batch_anomaly_scores")
out = {}
for rr in query_dicts(f"SELECT _batch_id, SUM(bronze_raw_count) AS raw_cnt, SUM(quarantine_count) AS quar_cnt, SUM(deduped_count) AS dedup_cnt FROM {CATALOG}.gold.reconciliation_matrix GROUP BY _batch_id ORDER BY _batch_id"):
    bid = rr["_batch_id"]; rc = max(1, int(rr["raw_cnt"] or 0))
    pvs = query_dicts(f"SELECT COUNT(*) AS c, SUM(CASE WHEN is_late_arrival THEN 1 ELSE 0 END) AS l, COALESCE(AVG(arrival_lag_hours),0) AS lag FROM {CATALOG}.silver.pv_events_clean WHERE _batch_id='{bid}'")[0]
    ers = query_dicts(f"SELECT COUNT(*) AS c, SUM(CASE WHEN source_purge_request THEN 1 ELSE 0 END) AS p, SUM(CASE WHEN NOT qa_signature_present THEN 1 ELSE 0 END) AS nq FROM {CATALOG}.silver.erp_batch_clean WHERE _batch_id='{bid}'")[0]
    dc = int(query_scalar(f"SELECT COUNT(*) FROM {CATALOG}.silver.schema_drift_events WHERE _batch_id='{bid}'") or 0)
    hc = int(bhc.get(bid, 0))
    feat = {
        "duplicate_rate": round(int(rr["dedup_cnt"] or 0) / rc, 4),
        "null_or_malformed_rate": round(int(rr["quar_cnt"] or 0) / rc, 4),
        "late_arrival_rate": round(int(pvs["l"] or 0) / max(1, int(pvs["c"] or 0)), 4),
        "avg_lag_hours": round(float(pvs["lag"] or 0.0), 2),
        "purge_request_rate": round(int(ers["p"] or 0) / max(1, int(ers["c"] or 0)), 4),
        "hold_conflict_count": hc,
        "schema_drift_count": dc,
        "missing_qa_sig_rate": round(int(ers["nq"] or 0) / max(1, int(ers["c"] or 0)), 4),
    }
    spark.sql(f"INSERT INTO {CATALOG}.ml.batch_anomaly_features VALUES ('{bid}', {rc}, {feat['duplicate_rate']}, {feat['null_or_malformed_rate']}, {feat['late_arrival_rate']}, {feat['avg_lag_hours']}, {feat['purge_request_rate']}, {hc}, {dc}, {feat['missing_qa_sig_rate']}, current_timestamp())")
    vec = _sc(feat); zps = sorted(zip(FEATURE_KEYS, vec), key=lambda kv: abs(kv[1]), reverse=True)
    mz = round(abs(zps[0][1]), 2); ifs = iso.score(vec)
    comp = min(100.0, round(ifs * 55.0 + min(mz, 6.0) * 6.0 + hc * 6.0, 2))
    tier = "CRITICAL" if comp >= 80 else ("HIGH" if comp >= 50 else ("MEDIUM" if comp >= 30 else "LOW"))
    td = ", ".join(f"{k}={feat[k]} (z={z:+.1f})" for k, z in zps[:4])
    prompt = f"In 2 concise sentences (max 55 words), explain this ML batch anomaly score strictly using these numbers: Batch={bid}, Score={comp}/100 ({tier}), IsolationForest={ifs}, HoldConflicts={hc}, Drivers={td}."
    fb = f"{bid} scored {comp}/100 ({tier}) with IsolationForest={ifs} and max z={mz}. Drivers: {td}; hold conflicts={hc}."
    rat = ai_query_cached(run_id, "ML_AI_FEATURE_EXPLAINER", MODEL_FAST, prompt, fb)
    spark.sql(f"INSERT INTO {CATALOG}.ml.batch_anomaly_scores VALUES ('{bid}', {ifs}, {mz}, {comp}, '{tier}', {str(comp >= 50.0).lower()}, '{sql_esc(td)}', '{sql_esc(rat)}', 'IsolationForest+ZScore-v1', current_timestamp())")
    out[bid] = {"score": comp, "tier": tier, "hold_conflicts": hc}

log_run(run_id, "ALL", "SCORING", "ML_RISK_SCORING", "SUCCEEDED", len(erp_rows), len(erp_rows), 0, 0, int((time.time()-t0)*1000), f"F1={f1}, Prec={prec}, Rec={rec}")
log_info_dict("ML_RISK_SCORING", {"eval": {"f1": f1, "precision": prec, "recall": rec}, "batches": out})
