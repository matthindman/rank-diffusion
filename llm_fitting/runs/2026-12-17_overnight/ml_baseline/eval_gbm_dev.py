#!/usr/bin/env python3
"""Fork C, Deliverable 2 (overnight push 2026-12-17): the frozen gradient-boosted baseline
(gbm_forecaster.forecast_gbm, gbm_ls_v1) scored on Suite A's exact Goal 2 design
(llm_fitting/runs/2026-11-25_common_model/round10_council/parsimony_ablation_g2.py) on the four
DEVELOPMENT panels, paired per origin against the 9-scalar P4_m3_9sc and the 12-scalar M0_R6.

    python -u eval_gbm_dev.py [--panels a,b] [--tag name] [--origins 0,1] [--skip-models]

Design copied from parsimony_ablation_g2.py: origins np.unique(round(linspace(min_train, T - max_h - 1, 5)));
training arrays X[:T0], R[:T0], floors[:T0]; absence-penalized training permanent rank; the common
truth-defined cohort (training top-K by permanent rank, present at T0-1) and its 7 strata (all, head <= K/16,
mid K/16..K/2, outer K/2..K, and terciles of training median |weekly change| within all); truth
Xr = X - med_K at T0-1+h; fair ensemble CRPS on truth-observed stratum members (>= 10); exact
[x_(2), x_(38)] coverage of M = 39 members.

Arms
  M0_R6, P4_m3_9sc  parsimony_fit_helper.fit_all_arms restricted to these two arms (pfh.ARMS filtered; the
                    two estimate_common calls that feed only the A3 / A5 arms are skipped, which leaves
                    these two arms' parameters unchanged), cr.filter_endpoints, then
                    gold._forecast_exact_single_pass(..., n_ens=39, seed=9000 + 100 * origin index): Suite A.
  GBM               gbm_forecaster.forecast_gbm(X_tr, R_tr, fl_tr, K, horizons, cohort all, n_ens=39,
                    seed=9000 + 100 * origin index).
  NC_EMP            context baseline: no change in centred log activity plus IID draws (seed
                    31 * (9000 + 100 * origin index) + h) from the pooled training h-week changes
                    Xr(t+h) - Xr(t) (both weeks observed) of the entity's training permanent-rank band
                    (cr._band_edges: K/64, K/32, K/16, K/8, K/4, K/2, K, N), pool capped at 200,000 draws.
Metrics (X only; the GBM forecasts no ranks, so Suite A's log-rank CRPS, head Brier and share metrics
are not computed here)
  x_crps, cov90, width, lo_miss, hi_miss, med_err as Suite A;
  kal_mae  Suite A's point MAE: the analytic Kalman point for the model arms, the median member otherwise;
  mm_mae   median-member MAE for every arm (like for like).
Paired comparison per origin: rel% = 100 (a - b) / b; mean over origins, SE (ddof 1), and the one-sided
90% bounds mean -/+ t(0.90, n_origins - 1) SE (Suite A's UB90 is the upper one).
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from scipy.stats import t as t_dist

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model/round10_council"))
sys.path.insert(0, str(HERE))

import common_rankdiff as cr  # noqa: E402
import round3_gold_benchmark as gold  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import gbm_forecaster as gbm  # noqa: E402

MODEL_ARMS = ("M0_R6", "P4_m3_9sc")
ALL_ARMS = MODEL_ARMS + ("GBM", "NC_EMP")
STRATA = ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high")
METRICS = ("x_crps", "cov90", "width", "lo_miss", "hi_miss", "med_err", "kal_mae", "mm_mae")
PAIRS = (("GBM", "P4_m3_9sc"), ("GBM", "M0_R6"), ("P4_m3_9sc", "M0_R6"), ("NC_EMP", "P4_m3_9sc"),
         ("GBM", "NC_EMP"))
REL_METRICS = ("x_crps", "kal_mae", "mm_mae")
N_ENS = 39
NC_POOL_CAP = 200_000


def fit_model_arms(X_tr, R_tr, K, fl_tr, spec_b):
    """pfh.fit_all_arms restricted to M0_R6 and P4_m3_9sc (identical parameters for these two arms)."""
    saved_arms, saved_est = pfh.ARMS, pfh.cr.estimate_common

    def est(*a, **kw):
        if kw.get("scale_moment") == "variance" or kw.get("innov_mode") == "gaussian":
            return None  # p_var_ref / p_gauss_ref feed only the A3_s2var / A5_gauss_innov arms
        return saved_est(*a, **kw)

    pfh.ARMS = [a for a in saved_arms if a[0] in MODEL_ARMS]
    pfh.cr.estimate_common = est
    try:
        return pfh.fit_all_arms(X_tr, R_tr, K, floors=fl_tr, spec_b=spec_b)
    finally:
        pfh.ARMS = saved_arms
        pfh.cr.estimate_common = saved_est


def nc_emp_forecast(Xr_tr, pr_ord, K, horizons, cohort_idx, n_ens, seed):
    T0, N = Xr_tr.shape
    edges = cr._band_edges(K, N)
    nb = len(edges) - 1
    band = np.clip(np.searchsorted(edges, pr_ord, side="left") - 1, 0, nb - 1)
    base = Xr_tr[T0 - 1, cohort_idx]
    cb = band[cohort_idx]
    out = {}
    for h in horizons:
        rng = np.random.default_rng(31 * int(seed) + int(h))
        ens = np.full((cohort_idx.size, n_ens), np.nan)
        if T0 - h >= 1:
            D = Xr_tr[h:] - Xr_tr[:-h]
            fin_all = D[np.isfinite(D)]
            for b in np.unique(cb):
                pool = D[:, band == b].ravel()
                pool = pool[np.isfinite(pool)]
                if pool.size < 50:
                    pool = fin_all
                if pool.size > NC_POOL_CAP:
                    pool = rng.choice(pool, NC_POOL_CAP, replace=False)
                rows = np.flatnonzero(cb == b)
                ens[rows] = base[rows, None] + rng.choice(pool, size=(rows.size, n_ens), replace=True)
        out[h] = ens
    return out


def score_x(X_ens, point, y_full, cohorts, n_ens):
    """X_ens: (N, n_ens) member rows by entity; point: (N,) or None (median member)."""
    res = {}
    for sname, idx in cohorts.items():
        obs = np.isfinite(y_full[idx])
        ix = idx[obs]
        d = {m: float("nan") for m in METRICS}
        d["n"] = int(ix.size)
        if ix.size >= 10:
            yt = y_full[ix]
            ens = X_ens[ix]
            es = np.sort(ens, axis=1)
            lo, hi = es[:, 1], es[:, n_ens - 2]
            mm = es[:, n_ens // 2]
            pt = point[ix] if point is not None else mm
            d.update(
                x_crps=float(np.mean(gold.fair_ensemble_crps(yt, ens))),
                cov90=float(np.mean((yt >= lo) & (yt <= hi))),
                width=float(np.mean(hi - lo)),
                lo_miss=float(np.mean(yt < lo)),
                hi_miss=float(np.mean(yt > hi)),
                med_err=float(np.median(mm - yt)),
                kal_mae=float(np.mean(np.abs(pt - yt))),
                mm_mae=float(np.mean(np.abs(mm - yt))),
            )
        res[sname] = d
    return res


def build_origin(X, R, floors, K, T0):
    """Suite A's cohorts and strata at origin T0 (copied from parsimony_ablation_g2.main)."""
    N = X.shape[1]
    X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
    pen = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
    pr = np.mean(pen, axis=0)
    o_pr = np.argsort(pr, kind="stable")
    pr_ord = np.empty(N, dtype=int)
    pr_ord[o_pr] = np.arange(1, N + 1)
    pres_T0 = np.isfinite(X[T0 - 1])
    all_K = np.flatnonzero((pr_ord <= K) & pres_T0)
    head_idx = np.flatnonzero((pr_ord <= K // 16) & pres_T0)
    mid_idx = np.flatnonzero((pr_ord > K // 16) & (pr_ord <= K // 2) & pres_T0)
    outer_idx = np.flatnonzero((pr_ord > K // 2) & (pr_ord <= K) & pres_T0)
    Xc_tr = X_tr - cr._top_k_center(X_tr, R_tr, K)
    with np.errstate(all="ignore"):
        vol_tr = np.nanmedian(np.abs(np.diff(Xc_tr[:, all_K], axis=0)), axis=0)
    vol_tr = np.where(np.isfinite(vol_tr), vol_tr, np.nanmedian(vol_tr))
    q33, q67 = np.quantile(vol_tr, [1.0 / 3.0, 2.0 / 3.0])
    cohorts = {
        "all": all_K,
        "head_K16": head_idx,
        "mid_K16_K2": mid_idx,
        "outer_K2_K": outer_idx,
        "vol_low": all_K[vol_tr <= q33],
        "vol_mid": all_K[(vol_tr > q33) & (vol_tr <= q67)],
        "vol_high": all_K[vol_tr > q67],
    }
    return X_tr, R_tr, fl_tr, pr_ord, cohorts


def aggregate(per_origin, horizons, n_orig):
    df = max(n_orig - 1, 1)
    t90 = float(t_dist.ppf(0.90, df=df))
    summ = {"t90": t90, "arms": {}, "pairs": {}}
    for an, rows in per_origin.items():
        if not rows:
            continue
        summ["arms"][an] = {}
        for h in horizons:
            hs = str(h)
            summ["arms"][an][hs] = {}
            for s in STRATA:
                summ["arms"][an][hs][s] = {m: float(np.nanmean([r[hs][s][m] for r in rows])) for m in METRICS}
    for a, b in PAIRS:
        if not per_origin.get(a) or not per_origin.get(b):
            continue
        key = f"{a}_vs_{b}"
        summ["pairs"][key] = {}
        for h in horizons:
            hs = str(h)
            summ["pairs"][key][hs] = {}
            for s in STRATA:
                d = {}
                for m in REL_METRICS:
                    va = np.array([r[hs][s][m] for r in per_origin[a]])
                    vb = np.array([r[hs][s][m] for r in per_origin[b]])
                    rel = 100.0 * (va - vb) / np.maximum(vb, 1e-9)
                    ok = np.isfinite(rel)
                    n = int(ok.sum())
                    mean = float(np.mean(rel[ok])) if n else float("nan")
                    se = float(np.std(rel[ok], ddof=1) / math.sqrt(n)) if n >= 2 else float("nan")
                    d[m] = dict(rel_pct=mean, se=se, lb90=mean - t90 * se, ub90=mean + t90 * se,
                                n_a_better=int(np.sum(rel[ok] < 0)), n=n, per_origin=[float(x) for x in rel])
                ca = np.array([r[hs][s]["cov90"] for r in per_origin[a]])
                cb = np.array([r[hs][s]["cov90"] for r in per_origin[b]])
                d["cov90_diff"] = float(np.nanmean(ca - cb))
                summ["pairs"][key][hs][s] = d
    return summ


def run_panel(pn, sel_origins, skip_models, log):
    cfg = gold.PANELS[pn]
    tp = time.time()
    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T, N = X.shape
    horizons = list(cfg["horizons"])
    max_h = max(horizons)
    min_train = 78 if T >= 180 else (36 if T >= 80 else 22)
    origins = np.unique(np.round(np.linspace(min_train, T - max_h - 1, 5)).astype(int)).tolist()
    med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
    Xr = X - med_K[:, None]
    log(f"\n=== {pn}: T={T} N={N} K={K} horizons={horizons} origins={origins} ===")
    per_origin = {an: [] for an in ALL_ARMS}
    timing = {"fit_models": [], "M0_R6": [], "P4_m3_9sc": [], "GBM": [], "NC_EMP": []}
    gbm_info = []
    used = []
    for oi, T0 in enumerate(origins):
        if sel_origins is not None and oi not in sel_origins:
            continue
        used.append(oi)
        to = time.time()
        X_tr, R_tr, fl_tr, pr_ord, cohorts = build_origin(X, R, floors, K, T0)
        all_K = cohorts["all"]
        Xr_true = {h: Xr[T0 - 1 + h] for h in horizons}
        med_T0 = float(med_K[T0 - 1])
        seed = 9000 + 100 * oi
        if not skip_models:
            t1 = time.time()
            arms_p = fit_model_arms(X_tr, R_tr, K, fl_tr, sb if cfg["spec_b"] else None)
            timing["fit_models"].append(time.time() - t1)
            for an in MODEL_ARMS:
                t2 = time.time()
                p = arms_p[an]
                filt = cr.filter_endpoints(X_tr, R_tr, p)
                fc = gold._forecast_exact_single_pass(filt, p, horizons, n_ens=N_ENS, seed=seed)
                ev = {}
                for h in horizons:
                    kal_pt = gold._analytical_kalman_point(filt, p, h, med_T0)
                    ev[str(h)] = score_x(fc[h]["X_cond"], kal_pt, Xr_true[h], cohorts, N_ENS)
                per_origin[an].append(ev)
                timing[an].append(time.time() - t2)
                del fc, filt
        t3 = time.time()
        fg, info = gbm.forecast_gbm(X_tr, R_tr, fl_tr, K, horizons, all_K, n_ens=N_ENS, seed=seed,
                                    return_info=True)
        timing["GBM"].append(time.time() - t3)
        gbm_info.append({str(h): info[h] for h in horizons})
        ev = {}
        for h in horizons:
            full = np.full((N, N_ENS), np.nan)
            full[all_K] = fg[h]
            ev[str(h)] = score_x(full, None, Xr_true[h], cohorts, N_ENS)
        per_origin["GBM"].append(ev)
        t4 = time.time()
        fn = nc_emp_forecast(X_tr - med_K[:T0, None], pr_ord, K, horizons, all_K, N_ENS, seed)
        ev = {}
        for h in horizons:
            full = np.full((N, N_ENS), np.nan)
            full[all_K] = fn[h]
            ev[str(h)] = score_x(full, None, Xr_true[h], cohorts, N_ENS)
        per_origin["NC_EMP"].append(ev)
        timing["NC_EMP"].append(time.time() - t4)
        line = " | ".join(
            f"h={h}: " + " ".join(f"{an}={per_origin[an][-1][str(h)]['all']['x_crps']:.4f}"
                                  for an in ALL_ARMS if per_origin[an])
            for h in horizons)
        log(f"  origin {oi} (T0={T0}, cohort {all_K.size}) {time.time() - to:.0f}s "
            f"[fit {timing['fit_models'][-1] if timing['fit_models'] else 0:.0f}s, GBM {timing['GBM'][-1]:.0f}s]: {line}")
    summ = aggregate(per_origin, horizons, len(used))
    return dict(panel=pn, T=T, N=N, K=K, horizons=horizons, origins=origins, origins_used=used,
                per_origin=per_origin, timing=timing, gbm_info=gbm_info, summary=summ,
                elapsed_sec=round(time.time() - tp, 1))


def print_panel(res, log):
    s = res["summary"]
    pn = res["panel"]
    log(f"\n--- {pn}: X-CRPS (all stratum), paired rel% with one-sided 90% bounds [LB, UB] over "
        f"{len(res['origins_used'])} origins ---")
    for h in res["horizons"]:
        hs = str(h)
        arms = s["arms"]
        crps = " ".join(f"{an}={arms[an][hs]['all']['x_crps']:.4f}/cov{arms[an][hs]['all']['cov90']:.3f}"
                        for an in ALL_ARMS if an in arms)
        prs = []
        for key in ("GBM_vs_P4_m3_9sc", "GBM_vs_M0_R6", "P4_m3_9sc_vs_M0_R6", "NC_EMP_vs_P4_m3_9sc"):
            if key in s["pairs"]:
                d = s["pairs"][key][hs]["all"]["x_crps"]
                prs.append(f"{key}: {d['rel_pct']:+.2f}% [{d['lb90']:+.2f}, {d['ub90']:+.2f}]")
        log(f"  h={h:>2}: {crps}\n        " + "; ".join(prs))
    log(f"  timing (s, mean per origin): " + ", ".join(
        f"{k}={np.mean(v):.1f}" for k, v in res["timing"].items() if v))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--panels", default=",".join(gold.PANELS.keys()))
    ap.add_argument("--tag", default=None)
    ap.add_argument("--origins", default=None)
    ap.add_argument("--skip-models", action="store_true")
    a = ap.parse_args()
    panels = a.panels.split(",")
    tag = a.tag or "_".join(p.split("_")[0] + ("" if len(p.split("_")) < 2 else p.split("_")[1][:3]) for p in panels)
    sel = None if a.origins is None else [int(x) for x in a.origins.split(",")]
    out_path = HERE / f"eval_gbm_dev_{tag}.json"
    t0 = time.time()

    def log(msg):
        print(msg, flush=True)

    log(f"eval_gbm_dev: panels={panels} gbm={gbm.VERSION} out={out_path.name} start={time.strftime('%F %T')}")
    results = {"gbm_version": gbm.VERSION, "n_ens": N_ENS, "arms": list(ALL_ARMS), "panels": {}}
    for pn in panels:
        res = run_panel(pn, sel, a.skip_models, log)
        results["panels"][pn] = res
        print_panel(res, log)
        results["elapsed_sec"] = round(time.time() - t0, 1)
        out_path.write_text(json.dumps(results, indent=1))
        log(f"  [{pn} done in {res['elapsed_sec']:.0f}s; saved {out_path.name}]")
    log(f"\nDone in {time.time() - t0:.0f}s at {time.strftime('%F %T')}")


if __name__ == "__main__":
    main()
