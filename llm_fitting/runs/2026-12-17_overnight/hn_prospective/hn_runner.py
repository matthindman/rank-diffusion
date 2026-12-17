#!/usr/bin/env python3
"""Registered evaluation for the prospective Hacker News test
(PROTOCOL_HN_PROSPECTIVE_2026-12-17.md §4-5). One pass.

  python3 -u hn_runner.py PANEL_DIR OUT_DIR [--stage all|e2|e3|e4|e5] [--quick]

PANEL_DIR holds the files written by hn_build_panel.py. --quick (dry runs only) uses 2 seeds,
2 origins, 3 gate reps and 200 bootstrap draws.

Conventions fixed here, before the run (they implement the protocol; where the protocol leaves a
choice open, the choice is written down here):
  * The model module is the frozen copy in ./frozen (commit fdaf0be), imported before every helper
    so that each helper's `import common_rankdiff` returns it. The sha256 of every frozen file is
    checked against FROZEN_HASHES.json at start; a mismatch aborts.
  * E3 Goal 1: `rival_models_suite.run_goal1` itself, unchanged, for M0_R6, P4_m3_9sc and R0-R6
    (Suite B convention). C2, A2, A3 and a second P4 come from the Suite A fitters
    (parsimony_fit_helper.fit_all_arms, parsimony_combo_check.fit_combo_arms) and are simulated
    with Suite A's convention (drift refined after deconvolution except for the closed-form C2),
    seeds 300-319, scored with structure_stats_id_aware. H10 uses Suite B's P4; H11 compares A3
    with the Suite A P4 (same fitter, same code path).
  * E4 Goal 2: `rival_models_suite.run_goal2`'s per-origin design (origins, cohorts, strata,
    seeds 9000 + 100*oi, eval_origin_universal), except that the universe is rebuilt at every
    origin from weeks < T0 (origin-safe). Forecast filters are called as in Suite B
    (filter_endpoints(X_tr, R_tr, p)). Baselines score X only, except no-change and rank-bin,
    which also score log rank. Rank-bin is gold's definition applied to every universe member.
    H5's point forecasts: P4's analytical Kalman point (gold._analytical_kalman_point with the
    top-K median at T0-1), EWMA (gold._tune_local_level_ewma on the training top-K), both scored
    by MAE on the all-cohort entities observed at T0-1+h.
  * E5 Gate v1: round3_frozen_gate.run_panel, unchanged, with its loader pointed at this panel.
  * H3: astra_v2/diag_lasting.py's statistic (its `estimate` copied verbatim below) on the
    full-panel universe; phi from the full-panel M0_R6 fit (phi affects only the reported q ratio,
    not the registered 1-week variance ratio).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
import time
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
OVN = HERE.parent
LLM = HERE.parents[2]
CM = LLM / "runs/2026-11-25_common_model"
FROZEN = HERE / "frozen"

for p_ in (LLM, CM / "fable_v2", CM / "rival_models_2026-12-10", CM / "round10_council", CM, OVN / "ml_baseline",
           HERE, FROZEN):
    sys.path.insert(0, str(p_))
import common_rankdiff as cr  # noqa: E402  (frozen copy: must be first)

assert Path(cr.__file__).resolve().parent == FROZEN.resolve(), cr.__file__
import round3_gold_benchmark as gold  # noqa: E402
import round3_frozen_gate as rfg  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import parsimony_combo_check as pcc  # noqa: E402
import rival_models_suite as rms  # noqa: E402
import diag_variogram_shape as dvs  # noqa: E402
import hn_build_panel as hbp  # noqa: E402
from scipy.optimize import nnls  # noqa: E402
from scipy.stats import t as t_dist  # noqa: E402

assert Path(cr.__file__).resolve().parent == FROZEN.resolve(), "a helper replaced the frozen model module"

PN = "hacker_news_domains"
CFG = dict(block=52, pres=0.75, W=13, H=52, gap=13, step=13, run_blk=26, horizons=[1, 4, 13, 26, 52], spec_b=False)
STRATA = ("all", "head_K16", "mid_K16_K2", "outer_K2_K", "vol_low", "vol_mid", "vol_high")
PROGRAM_ARMS = ["M0_R6", "P4_m3_9sc", "C2_9sc_pure_param", "A2_svol0", "A3_s2var"]
RIVALS = ["R0_rw_raw", "R1_gibrat_core", "R2_ar1_fixedhome", "R3_firm_gabaix", "R4_atlas_smooth", "R5_neutral_wf",
          "R6_iniguez_flux"]
BASELINES = ["B_no_change", "B_ewma", "B_rank_bin", "B_rw_emp", "GBM"]


# --------------------------------------------------------------------------- utilities
def sha256(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def check_hashes() -> dict:
    reg = json.loads((HERE / "FROZEN_HASHES.json").read_text())
    got = {}
    for rel, h in reg.items():
        fp = LLM / rel
        got[rel] = sha256(fp) if fp.exists() else None
        if got[rel] != h:
            raise SystemExit(f"FROZEN HASH MISMATCH: {rel}: registered {h}, found {got[rel]}")
    return got


def js(o):
    if isinstance(o, dict):
        return {str(k): js(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [js(v) for v in o]
    if isinstance(o, np.ndarray):
        return js(o.tolist())
    if isinstance(o, (np.floating, float)):
        return None if not np.isfinite(o) else float(o)
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    return o


def load_panel(panel_dir: Path):
    full = dict(np.load(panel_dir / "hn_panel_full.npz", allow_pickle=True))
    lng = dict(np.load(panel_dir / "hn_weekly_long.npz"))
    sto = dict(np.load(panel_dir / "hn_story_points.npz"))
    return full, lng, sto


def install_panel(full: dict):
    data = dict(X=full["X"], R=full["R"], C=full["C"], floors=full["floors"], rperm=full["rperm"],
                pres=full["pres"], dates=full["dates"], K=full["K"])
    gold.PANELS[PN] = CFG
    rfg.PANELS[PN] = dict(spec_b=False)
    og, orf = gold.load_cached, rfg.load_cached
    gold.load_cached = lambda pn: (data, None) if pn == PN else og(pn)
    rfg.load_cached = lambda pn: (data, None) if pn == PN else orf(pn)


# --------------------------------------------------------------------------- E2 stylized facts
def estimate(x, phi):  # verbatim from astra_v2/diag_lasting.py
    T = len(x)
    hs = np.arange(1, min(T // 2, 26) + 1)
    y = []
    for h in hs:
        d = x[h:] - x[:-h]
        d -= np.nanmean(d, axis=1, keepdims=True)
        y.append(np.nansum(d * d) / max(1, np.isfinite(d).sum() - len(d)))
    A = np.column_stack([np.ones(len(hs)), 1 - phi ** hs, hs])
    c = nnls(A, y)[0]
    return c[2], y[0]


def temperament(X, R, fl, K, phi, X_alt=None):
    """astra_v2/diag_lasting.run on arrays; X_alt replaces X (null worlds) but not the cohort/centre."""
    idx = np.argsort(np.where(np.isfinite(R), R, fl[:, None]).mean(axis=0), kind="stable")[:K]
    ctr = cr._top_k_center(X, R, K)
    x = ((X if X_alt is None else X_alt) - ctr)[:, idx]
    half = len(x) // 2
    out = []
    with np.errstate(all="ignore"):
        for tr, te in [(x[:half], x[half:]), (x[half:], x[:half])]:
            diff = np.diff(tr, axis=0)
            diff -= np.nanmean(diff, axis=1, keepdims=True)
            score = np.nanmedian(np.abs(diff), axis=0)
            for lo, hi in [(0, K // 16), (K // 16, K // 4), (K // 4, K)]:
                ok = ((np.arange(K) >= lo) & (np.arange(K) < hi) & (np.isfinite(tr).mean(axis=0) >= .5)
                      & (np.isfinite(te).mean(axis=0) >= .5) & np.isfinite(score))
                ids = np.flatnonzero(ok)
                qs = np.array_split(ids[np.argsort(score[ids])], 3)
                out.append([estimate(te[:, i], phi) for i in qs])
    m = np.array(out)
    ratio = m[:, 2].mean(axis=0) / m[:, 0].mean(axis=0)
    return dict(q_ratio=float(ratio[0]), D1_ratio=float(ratio[1]), n_cells=int(m.shape[0]))


def compound_poisson_world(full, sto, K, seed):
    X, R, fl, Cm = full["X"].astype(float), full["R"].astype(float), full["floors"], full["C"].astype(float)
    T, B = X.shape
    idx = np.argsort(np.where(np.isfinite(R), R, fl[:, None]).mean(axis=0), kind="stable")[:K]
    band = np.full(B, -1)
    for b, (lo, hi) in enumerate([(0, K // 16), (K // 16, K // 4), (K // 4, K)]):
        band[idx[lo:hi]] = b
    md = np.asarray(full["member_dom"], dtype=np.int64)
    lut = np.full(int(max(md.max(), sto["dom"].max())) + 1, -1, dtype=np.int64)
    lut[md] = np.arange(md.size)
    s_col = lut[sto["dom"]]
    s_band = np.where(s_col >= 0, band[np.maximum(s_col, 0)], -1)
    rng = np.random.default_rng(seed)
    Xn = X.copy()
    half = T // 2
    for (w0, w1) in [(0, half), (half, T)]:
        in_h = (sto["week"] >= w0) & (sto["week"] < w1)
        for b in range(3):
            cols = np.flatnonzero(band == b)
            pool = sto["points"][in_h & (s_band == b)].astype(float)
            if not cols.size or not pool.size:
                continue
            lam = Cm[w0:w1, cols].sum(axis=0) / (w1 - w0)
            n = rng.poisson(lam, size=(w1 - w0, cols.size))
            draws = rng.choice(pool, size=int(n.sum()), replace=True)
            flat = n.ravel()
            ends = np.cumsum(flat)
            cs = np.concatenate([[0.0], np.cumsum(draws)])
            S = (cs[ends] - cs[ends - flat]).reshape(n.shape)
            Xn[w0:w1, cols] = np.where(n > 0, np.log1p(S), np.nan)
    return Xn


def production_split(full, K, n_boot=500, seed=11):
    X, R, fl, Cm = full["X"].astype(float), full["R"].astype(float), full["floors"], full["C"].astype(float)
    T = X.shape[0]
    idx = np.argsort(np.where(np.isfinite(R), R, fl[:, None]).mean(axis=0), kind="stable")[:K]
    Pw = np.where(np.isfinite(X), np.round(np.expm1(X)), 0.0)[:, idx]
    Cw = Cm[:, idx]
    nbk = T // 13
    Pb = np.array([Pw[13 * b:13 * b + 13].sum(axis=0) for b in range(nbk)])
    Cb = np.array([Cw[13 * b:13 * b + 13].sum(axis=0) for b in range(nbk)])
    ok = (Pb >= 1) & (Cb >= 1)
    with np.errstate(all="ignore"):
        Xb = np.where(ok, np.log(Pb), np.nan)
        Nb = np.where(ok, np.log(Cb), np.nan)
    dX, dN, ent = [], [], []
    for b in range(nbk - 4):
        m = np.isfinite(Xb[b]) & np.isfinite(Xb[b + 4])
        ax = Xb[b + 4, m] - Xb[b, m]
        an = Nb[b + 4, m] - Nb[b, m]
        dX.append(ax - ax.mean())
        dN.append(an - an.mean())
        ent.append(np.flatnonzero(m))
    dX, dN, ent = np.concatenate(dX), np.concatenate(dN), np.concatenate(ent)

    def share(sel):
        return float(np.sum(dN[sel] * dX[sel]) / np.sum(dX[sel] ** 2))

    s = share(np.arange(dX.size))
    rng = np.random.default_rng(seed)
    ue = np.unique(ent)
    rows = {e: np.flatnonzero(ent == e) for e in ue}
    bs = []
    for _ in range(n_boot):
        pick = rng.choice(ue, size=ue.size, replace=True)
        bs.append(share(np.concatenate([rows[e] for e in pick])))
    return dict(share_items=s, share_items_ci90=[float(np.quantile(bs, .05)), float(np.quantile(bs, .95))],
                share_per_item=1 - s, n_pairs=int(dX.size), n_entities=int(ue.size))


def e2_stylized(full, sto, K, phi, quick):
    X, R, fl = full["X"].astype(float), full["R"].astype(float), full["floors"]
    T = X.shape[0]
    out = {}
    emp = gold.structure_stats(X, R, K, CFG)
    out["emp_gold"] = emp
    out["H1_stat"] = float(emp["dep_imm_cross_frac"] + emp["dep_return13_frac"])
    Xc, band_of, nb, pr_ord, pres = dvs.band_setup(X, R, fl, K)
    st = dvs.inc_stats(Xc, band_of, nb, [1, 2, 4, 8, 13, 26, 52])
    out["tail_ratio"] = {h: st.get(f"pool|{h}", {}).get("ratio_iqr") for h in [1, 2, 4, 8, 13, 26, 52]}
    nbk = T // 13
    Xb = np.full((nbk, X.shape[1]), np.nan)
    with np.errstate(all="ignore"):
        for b in range(nbk):
            blk = Xc[13 * b:13 * b + 13]
            cnt = np.isfinite(blk).sum(axis=0)
            Xb[b] = np.where(cnt >= 7, np.nanmean(blk, axis=0), np.nan)
    stb = dvs.inc_stats(Xb, band_of, nb, [1, 2, 3, 4])
    out["tail_ratio_block13"] = {13 * l: stb.get(f"pool|{l}", {}).get("ratio_iqr") for l in [1, 2, 3, 4]}
    out["tail_detail"] = {k: v for k, v in st.items() if k.startswith("pool|")}
    out["temperament"] = temperament(X, R, fl, K, phi)
    nulls = [temperament(X, R, fl, K, phi, X_alt=compound_poisson_world(full, sto, K, 700 + s))["D1_ratio"]
             for s in range(2 if quick else 20)]
    out["temperament_null_D1"] = nulls
    out["temperament_null_q95"] = float(np.percentile(nulls, 95))
    out["production_split"] = production_split(full, K)
    # X3 rank-1 tenure and share
    A = np.where(np.isfinite(X), np.expm1(np.clip(X, 0, 40)), 0.0)
    totK = np.sum(np.where(np.isfinite(R) & (R <= K), A, 0.0), axis=1)
    occ = np.array([int(np.flatnonzero(R[t] == 1)[0]) if np.any(R[t] == 1) else -1 for t in range(T)])
    vals, cnts = np.unique(occ[occ >= 0], return_counts=True)
    j = int(vals[np.argmax(cnts)])
    sh = A[:, j] / np.maximum(totK, 1.0)
    out["X3_rank1"] = dict(weeks_at_1=int(cnts.max()), share_first52=float(sh[:52].mean()),
                           share_last52=float(sh[-52:].mean()), n_distinct_rank1=int(vals.size))
    # scope notes
    idx = np.argsort(np.where(np.isfinite(R), R, fl[:, None]).mean(axis=0), kind="stable")[:K]
    outer = idx[K // 2:K]
    pts_outer = A[:, outer][np.isfinite(X[:, outer])]
    out["S2_median_weekly_points_outer"] = float(np.median(pts_outer))
    out["S2_fires"] = bool(np.median(pts_outer) < 10)
    tot_first, tot_last = float(totK[:52].mean()), float(totK[-52:].mean())
    out["S3_topK_points_change"] = tot_last / tot_first - 1.0
    out["S3_fires"] = bool(tot_last / tot_first - 1.0 < -0.30)
    return out


# --------------------------------------------------------------------------- E3 Goal 1
def e3_goal1(full, K, out_dir: Path, quick):
    ns = 2 if quick else 20
    rms.OUT_DIR = out_dir
    rms.run_goal1([PN], n_seeds=ns)
    suiteB = json.loads((out_dir / "rival_g1_hacker.json").read_text())
    X, R, fl = full["X"].astype(float), full["R"].astype(float), full["floors"]
    T = X.shape[0]
    pf = pfh.fit_all_arms(X, R, K, fl, None)
    arms = {"P4_m3_9sc_suiteA": (pf["P4_m3_9sc"], True), "A2_svol0": (pf["A2_svol0"], True),
            "A3_s2var": (pf["A3_s2var"], True)}
    try:
        combo = pcc.fit_combo_arms(X, R, K, fl, None)
        arms["C2_9sc_pure_param"] = (combo["C2_9sc_pure_param"], False)
    except ZeroDivisionError:
        print("  C2 not constructible on the full panel (Gaussian base fit has no jumps): not run", flush=True)
    nb = T // CFG["block"]
    start = T - nb * CFG["block"]
    m_blk0 = gold.wmean(X, start, start + CFG["block"], min(CFG["pres"], 0.75))
    with np.errstate(all="ignore"):
        m_all = np.nanmean(X, axis=0)
    fill_v = float(np.nanmin(m_all))
    m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))
    extra = {}
    for an, (p, refine) in arms.items():
        L0_dec = cr.deconvolve_starting_ladder(p, m_blk0, block=CFG["block"], iters=5)
        if refine:
            dz_d, dg_d, _ = cr._refine_drift_smooth(p, L0_dec)
            p = cr.replace(p, drift_z=dz_d, drift_g=dg_d)
        sims = []
        for sd in range(ns):
            Xs, Rs, ids_s = cr.simulate_common_panel(p, L0_dec, T_sim=T, seed=300 + sd, apply_absence=True)
            sims.append(rms.structure_stats_id_aware(Xs, Rs, K, CFG, ids=ids_s))
        extra[an] = gold._agg_structure_sims(sims)
        a = extra[an]
        print(f"  G1 {an:<20} bnd={a['boundary_ratio']['median']:.3f} t10={a['turnover']['10']['median']:.3f} "
              f"dep={a['dep_rate']['median']:.4f}", flush=True)
    emp = suiteB["panels"][PN]["emp"]
    keys = [("boundary_ratio", None), ("turnover", "10"), ("turnover", str(K // 64)), ("turnover", str(K // 4)),
            ("occ_change", "1"), ("head_share", None), ("dep_rate", None), ("dep_imm_cross_frac", None)]

    def inband(agg):
        n = 0
        res = {}
        for k1, k2 in keys:
            e = emp[k1] if k2 is None else emp[k1][k2]
            b = agg[k1] if k2 is None else agg[k1][k2]
            ok = bool(np.isfinite(e) and b["q05"] is not None and b["q05"] <= e <= b["q95"])
            res[f"{k1}{'' if k2 is None else '_' + k2}"] = dict(emp=e, q05=b["q05"], med=b["median"], q95=b["q95"], inband=ok)
            n += ok
        return n, res

    inb = {}
    for an, v in suiteB["panels"][PN]["arms"].items():
        inb[an] = inband(v["agg"])
    for an, v in extra.items():
        inb[an] = inband(v)
    return dict(suiteB_file="rival_g1_hacker.json", extra=extra, emp=emp, inband={k: v[0] for k, v in inb.items()},
                inband_detail={k: v[1] for k, v in inb.items()})


# --------------------------------------------------------------------------- E4 Goal 2
def rank_bin_ens(R_tr, topK, logr_now_all, K, h, n_ens, seed):
    rng_rb = np.random.default_rng(seed)
    bin_edges = np.linspace(0.0, np.log(K + 1.0) + 1e-6, 21)
    lr_tr_cur = np.log(np.where(np.isfinite(R_tr[:-h, topK]) & (R_tr[:-h, topK] <= K), R_tr[:-h, topK], K + 1.0))
    lr_tr_fut = np.log(np.where(np.isfinite(R_tr[h:, topK]) & (R_tr[h:, topK] <= K), R_tr[h:, topK], K + 1.0))
    N = logr_now_all.size
    rb = np.empty((N, n_ens))
    cbin = np.clip(np.searchsorted(bin_edges, logr_now_all, side="right") - 1, 0, 19)
    tbin = np.clip(np.searchsorted(bin_edges, lr_tr_cur, side="right") - 1, 0, 19)
    for b in range(20):
        who = np.flatnonzero(cbin == b)
        if not who.size:
            continue
        pool = lr_tr_fut[tbin == b]
        rb[who] = logr_now_all[who, None] if pool.size < 20 else rng_rb.choice(pool, size=(who.size, n_ens), replace=True)
    return rb


def e4_goal2(lng, K, quick, gbm_mod):
    T = int(lng["T"])
    n_dom = int(lng["n_dom"])
    week, dom, P, C, M = lng["week"], lng["dom"], lng["P"], lng["C"], lng["M"]
    horizons = CFG["horizons"]
    n_ens = 39
    origins = np.unique(np.round(np.linspace(78, T - max(horizons) - 1, 5)).astype(int)).tolist()
    if quick:
        origins = origins[:2]
    t90 = float(t_dist.ppf(0.90, df=max(1, len(origins) - 1)))
    per = {}
    kal = {}
    timing = {}
    for oi, T0 in enumerate(origins):
        t_o = time.time()
        U = hbp.build_universe(week, dom, P, C, M, n_dom, T, K, T0)
        X, R, fl = U["X"], U["R"], U["floors"]
        N = X.shape[1]
        med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
        Xr = X - med_K[:, None]
        A = np.where(np.isfinite(X), np.expm1(np.clip(X, 0.0, 40.0)), 0.0)
        tot_K = np.sum(np.where(np.isfinite(R) & (R <= K), A, 0.0), axis=1)
        S_share = A / np.maximum(tot_K[:, None], 1.0)
        X_tr, R_tr, fl_tr = X[:T0], R[:T0], fl[:T0]
        pen = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
        pr = np.mean(pen, axis=0)
        pr_ord = np.empty(N, dtype=int)
        pr_ord[np.argsort(pr, kind="stable")] = np.arange(1, N + 1)
        pres_T0 = np.isfinite(X[T0 - 1])
        all_K = np.flatnonzero((pr_ord <= K) & pres_T0)
        head_idx = np.flatnonzero((pr_ord <= K // 16) & pres_T0)
        mid_idx = np.flatnonzero((pr_ord > K // 16) & (pr_ord <= K // 2) & pres_T0)
        outer_idx = np.flatnonzero((pr_ord > K // 2) & (pr_ord <= K) & pres_T0)
        hd_eval_idx = np.flatnonzero((pr_ord <= K // 4) & pres_T0)
        med_tr = cr._top_k_center(X_tr, R_tr, K)[:, 0]
        Xc_tr = X_tr - med_tr[:, None]
        with np.errstate(all="ignore"):
            vol_tr = np.nanmedian(np.abs(np.diff(Xc_tr[:, all_K], axis=0)), axis=0)
        vol_tr = np.where(np.isfinite(vol_tr), vol_tr, np.nanmedian(vol_tr))
        q33, q67 = np.quantile(vol_tr, [1.0 / 3.0, 2.0 / 3.0])
        cohorts = {"all": all_K, "head_K16": head_idx, "mid_K16_K2": mid_idx, "outer_K2_K": outer_idx,
                   "vol_low": all_K[vol_tr <= q33], "vol_mid": all_K[(vol_tr > q33) & (vol_tr <= q67)],
                   "vol_high": all_K[vol_tr > q67]}
        Xr_true = {h: Xr[T0 - 1 + h] for h in horizons}
        R_true = {h: R[T0 - 1 + h] for h in horizons}
        S_true = {h: S_share[T0 - 1 + h] for h in horizons}
        S_T0 = S_share[T0 - 1]
        sd_o = 9000 + 100 * oi

        fits = rms.fit_all_rivals(X_tr, R_tr, K, fl_tr, spec_b=None)
        pf = pfh.fit_all_arms(X_tr, R_tr, K, fl_tr, None)
        try:
            combo = pcc.fit_combo_arms(X_tr, R_tr, K, fl_tr, None)
            fits["C2_9sc_pure_param"] = combo["C2_9sc_pure_param"]
        except ZeroDivisionError:
            # Registered before the run (found in the synthetic dry run): the frozen constructor divides by the
            # Gaussian base fit's jump rate, which is 0 when that fit switches jumps off while the meta fit keeps
            # them. C2 is then 'not run' at this origin and G3 is not adjudicated.
            fits["C2_9sc_pure_param"] = None
        fits["A2_svol0"] = pf["A2_svol0"]
        fits["A3_s2var"] = pf["A3_s2var"]
        fits["P4_suiteA"] = pf["P4_m3_9sc"]
        common_arms = {"M0_R6", "P4_m3_9sc", "R1_gibrat_core", "R4_atlas_smooth", "C2_9sc_pure_param", "A2_svol0",
                       "A3_s2var", "P4_suiteA"}
        last_Xr = np.full(N, np.nan)
        for t in range(T0):
            f = np.isfinite(Xr[t])
            last_Xr[f] = Xr[t, f]
        topK = np.argsort(pr, kind="stable")[:K]
        alpha_ll, ewma_Xr = gold._tune_local_level_ewma(Xr[:T0], topK)
        r_now = R[T0 - 1]
        logr_now = np.log(np.where(np.isfinite(r_now) & (r_now <= K), r_now, K + 1.0))

        def rep(v):
            return np.repeat(np.asarray(v, float)[:, None], n_ens, axis=1)

        ev_all = {}
        kal_o = {}
        for an in PROGRAM_ARMS + RIVALS + ["P4_suiteA"]:
            af = fits[an]
            if af is None:
                continue
            if an in common_arms:
                filt = cr.filter_endpoints(X_tr, R_tr, af)
                fc = gold._forecast_exact_single_pass(filt, af, horizons, n_ens=n_ens, seed=sd_o)
                if an in ("P4_m3_9sc", "M0_R6"):
                    kal_o[an] = {}
                    for h in horizons:
                        kp = gold._analytical_kalman_point(filt, af, h, med_K[T0 - 1])
                        y = Xr_true[h][all_K]
                        ok = np.isfinite(y)
                        kal_o[an][str(h)] = float(np.mean(np.abs(y[ok] - kp[all_K][ok])))
            elif an == "R0_rw_raw":
                fc = rms.forecast_r0_rw_raw(af, X_tr, R_tr, horizons, n_ens, sd_o)
            elif an == "R2_ar1_fixedhome":
                fc = rms.forecast_r2_ar1_fixedhome(af, X_tr, R_tr, horizons, n_ens, sd_o)
            elif an == "R3_firm_gabaix":
                fc = rms.forecast_r3_firm_gabaix(af, X_tr, R_tr, horizons, n_ens, sd_o)
            elif an == "R5_neutral_wf":
                fc = rms.forecast_r5_neutral_wf(af, X_tr, R_tr, horizons, n_ens, sd_o)
            elif an == "R6_iniguez_flux":
                fc = rms.forecast_r6_iniguez_flux(af, X_tr, R_tr, horizons, n_ens, sd_o)
            ev_all[an] = rms.eval_origin_universal(fc, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts, head_idx,
                                                   hd_eval_idx, n_ens)
        for b in ("B_ewma", "B_no_change"):
            kal_o[b] = {}
            for h in horizons:
                y = Xr_true[h][all_K]
                ok = np.isfinite(y)
                pt = (ewma_Xr if b == "B_ewma" else last_Xr)[all_K]
                kal_o[b][str(h)] = float(np.mean(np.abs(y[ok] - pt[ok])))
        # baselines
        fc_no = {h: dict(X_cond=rep(last_Xr), R=rep(r_now), S=rep(S_T0), exited=np.zeros((N, n_ens), bool)) for h in horizons}
        ev_all["B_no_change"] = rms.eval_origin_universal(fc_no, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts,
                                                          head_idx, hd_eval_idx, n_ens)
        fc_ew = {h: dict(X_cond=rep(ewma_Xr), R=rep(r_now), S=rep(S_T0), exited=np.zeros((N, n_ens), bool)) for h in horizons}
        ev_all["B_ewma"] = rms.eval_origin_universal(fc_ew, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts,
                                                     head_idx, hd_eval_idx, n_ens)
        fc_rb = {}
        for h in horizons:
            rb = rank_bin_ens(R_tr, topK, logr_now, K, h, n_ens, 5000 + oi * 100 + h)
            fc_rb[h] = dict(X_cond=rep(last_Xr), R=np.exp(rb), S=rep(S_T0), exited=np.zeros((N, n_ens), bool))
        ev_all["B_rank_bin"] = rms.eval_origin_universal(fc_rb, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts,
                                                         head_idx, hd_eval_idx, n_ens)
        lv = np.arange(1, n_ens + 1) / (n_ens + 1.0)
        fc_rw = {}
        strat_of = np.where(pr_ord <= K // 16, 0, np.where(pr_ord <= K // 2, 1, np.where(pr_ord <= K, 2, 3)))
        for h in horizons:
            ens = rep(last_Xr)
            for s in range(3):
                cols = np.flatnonzero(strat_of == s)
                d = (Xr[h:T0, cols] - Xr[:T0 - h, cols]).ravel()
                d = d[np.isfinite(d)]
                q = np.quantile(d, lv) if d.size >= 50 else np.zeros(n_ens)
                ens[strat_of == s] = last_Xr[strat_of == s, None] + q[None, :]
            fc_rw[h] = dict(X_cond=ens, R=rep(r_now), S=rep(S_T0), exited=np.zeros((N, n_ens), bool))
        ev_all["B_rw_emp"] = rms.eval_origin_universal(fc_rw, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts,
                                                       head_idx, hd_eval_idx, n_ens)
        # Amendment A2 (before any Hacker News value was seen): the same empirical increments, but members drawn
        # IID (the fair ensemble CRPS is unbiased for exchangeable draws; fixed quantile members score ~2% low).
        rng_rw = np.random.default_rng(sd_o + 77)
        fc_rwi = {}
        for h in horizons:
            ens = rep(last_Xr)
            for s in range(3):
                cols = np.flatnonzero(strat_of == s)
                d = (Xr[h:T0, cols] - Xr[:T0 - h, cols]).ravel()
                d = d[np.isfinite(d)]
                sel = strat_of == s
                if d.size >= 50:
                    ens[sel] = last_Xr[sel, None] + rng_rw.choice(d, size=(int(sel.sum()), n_ens), replace=True)
            fc_rwi[h] = dict(X_cond=ens, R=rep(r_now), S=rep(S_T0), exited=np.zeros((N, n_ens), bool))
        ev_all["B_rw_emp_iid"] = rms.eval_origin_universal(fc_rwi, Xr_true, R_true, S_true, S_T0, K, horizons,
                                                           cohorts, head_idx, hd_eval_idx, n_ens)
        if gbm_mod is not None:
            t_g = time.time()
            gf = gbm_mod.forecast_gbm(X_tr, R_tr, fl_tr, K, horizons, all_K, n_ens=n_ens, seed=sd_o)
            fc_g = {}
            for h in horizons:
                ens = np.full((N, n_ens), np.nan)
                ens[all_K] = gf[h]
                fc_g[h] = dict(X_cond=ens, R=rep(r_now), S=rep(S_T0), exited=np.zeros((N, n_ens), bool))
            ev_all["GBM"] = rms.eval_origin_universal(fc_g, Xr_true, R_true, S_true, S_T0, K, horizons, cohorts,
                                                      head_idx, hd_eval_idx, n_ens)
            timing[f"gbm_{T0}"] = round(time.time() - t_g, 1)
        per[T0] = ev_all
        kal[T0] = kal_o
        timing[str(T0)] = round(time.time() - t_o, 1)
        print(f"  origin T0={T0}: N={N} cohort={all_K.size} done in {timing[str(T0)]}s", flush=True)

    arms = [a for a in per[origins[0]].keys() if all(a in per[o] for o in origins)]
    summ = {}
    for an in arms:
        a_sum = {}
        for h in horizons:
            hs = str(h)
            st = {}
            for sname in STRATA:
                sd_d = {}
                for mk in ("x_crps", "lr_crps", "cov90", "med_mae", "width"):
                    vals = np.array([per[o][an][hs]["strata"][sname][mk] for o in origins])
                    sd_d[mk] = float(np.nanmean(vals))
                    for ref in ("P4_m3_9sc", "M0_R6"):
                        if mk in ("x_crps", "lr_crps", "med_mae"):
                            bv = np.array([per[o][ref][hs]["strata"][sname][mk] for o in origins])
                            rel = 100.0 * (vals - bv) / np.maximum(bv, 1e-9)
                            se = float(np.nanstd(rel, ddof=1) / math.sqrt(len(origins))) if len(origins) > 1 else float("nan")
                            sd_d[f"{mk}_rel_{ref}"] = float(np.nanmean(rel))
                            sd_d[f"{mk}_rel_{ref}_ub90"] = float(np.nanmean(rel) + t90 * se)
                            sd_d[f"{mk}_rel_{ref}_lb90"] = float(np.nanmean(rel) - t90 * se)
                st[sname] = sd_d
            a_sum[hs] = dict(strata=st,
                             fbrier_hd=float(np.mean([per[o][an][hs]["fbrier_hd"] for o in origins])),
                             share_hd_mae_ppm=float(np.mean([per[o][an][hs]["share_hd_mae_ppm"] for o in origins])))
        summ[an] = a_sum
    kal_m = {an: {str(h): float(np.mean([kal[o][an][str(h)] for o in origins])) for h in horizons}
             for an in ("P4_m3_9sc", "M0_R6", "B_ewma", "B_no_change")}
    return dict(origins=origins, horizons=horizons, summary=summ, point_mae=kal_m, per_origin=per, timing=timing)


# --------------------------------------------------------------------------- E5 gate
def e5_gate(quick):
    if quick:
        return rfg.run_panel(PN, rfg.PANELS[PN], n_splits=5, reps=3, boot=200)
    return rfg.run_panel(PN, rfg.PANELS[PN], n_splits=5, reps=20, boot=2000)


# --------------------------------------------------------------------------- scoring
def score(res: dict) -> dict:
    out = {}
    e2, e3, e4, e5 = res.get("E2"), res.get("E3"), res.get("E4"), res.get("E5")
    if e2:
        out["H1"] = dict(stat=e2["H1_stat"], rule=">= 0.85", passed=e2["H1_stat"] >= 0.85)
        tr = e2["tail_ratio"]
        out["H2"] = dict(stat={h: tr.get(h) for h in ("13", "26", "52")}, rule="> 1.3 at 13, 26, 52",
                         passed=all(tr.get(h) is not None and tr[h] > 1.3 for h in ("13", "26", "52")))
        tb = e2["tail_ratio_block13"]
        out["H2b"] = dict(stat={h: tb.get(h) for h in ("26", "52")}, rule="> 1.3 at block lags 2 and 4",
                          passed=all(tb.get(h) is not None and tb[h] > 1.3 for h in ("26", "52")))
        d1 = e2["temperament"]["D1_ratio"]
        out["H3"] = dict(stat=d1, null_q95=e2["temperament_null_q95"], rule=">= 2.0 and > null q95",
                         passed=bool(d1 >= 2.0 and d1 > e2["temperament_null_q95"]))
    if e4:
        S = e4["summary"]
        hs = [str(h) for h in e4["horizons"]]
        cov = [S["P4_m3_9sc"][h]["strata"]["all"]["cov90"] for h in hs]
        out["H4"] = dict(stat=cov, rule="in [0.86, 0.94] at >= 4/5 horizons",
                         passed=sum(0.86 <= c <= 0.94 for c in cov) >= 4)
        lr = [(S["P4_m3_9sc"][h]["strata"]["all"]["lr_crps"], S["B_rank_bin"][h]["strata"]["all"]["lr_crps"]) for h in hs]
        pm = e4["point_mae"]
        mae = [(pm["P4_m3_9sc"][h], pm["B_ewma"][h]) for h in hs]
        out["H5"] = dict(stat=dict(lr_crps_P4_vs_rankbin=lr, mae_P4kalman_vs_ewma=mae),
                         rule="P4 lower at >= 4/5 horizons on both",
                         passed=sum(a < b for a, b in lr) >= 4 and sum(a < b for a, b in mae) >= 4)
        res6 = {}
        for r in ("R0_rw_raw", "R2_ar1_fixedhome", "R5_neutral_wf", "R6_iniguez_flux"):
            res6[r] = sum(S[r][h]["strata"]["all"]["x_crps_rel_P4_m3_9sc"] > 0 for h in hs)
        out["H6"] = dict(stat=res6, rule="P4 lower at >= 4/5 horizons vs every off-the-shelf rival",
                         passed=all(v >= 4 for v in res6.values()))
        res7 = {}
        for r in ("R1_gibrat_core", "R3_firm_gabaix", "R4_atlas_smooth"):
            res7[r] = float(np.mean([S[r][h]["strata"]["all"]["x_crps_rel_P4_m3_9sc"] for h in hs]))
        out["H7"] = dict(stat=res7, rule="rival worse than P4 (mean rel X-CRPS over horizons > 0) for each",
                         passed=all(v > 0 for v in res7.values()))
        r8 = float(np.mean([S["P4_m3_9sc"][h]["strata"]["all"]["x_crps_rel_M0_R6"] for h in hs]))
        out["H8"] = dict(stat=r8, rule="|P4 vs M0_R6| <= 2%", passed=abs(r8) <= 2.0)
        r9 = {h: S["A3_s2var"][h]["strata"]["head_K16"]["x_crps_rel_M0_R6"] for h in ("26", "52") if h in hs}
        out["H9"] = dict(stat=r9, rule="A3 worse than M0_R6 at head, h=26 and 52",
                         passed=len(r9) == 2 and all(v > 0 for v in r9.values()))
        if "GBM" in S:
            g1 = S["GBM"]["1"]["strata"]["all"]["x_crps_rel_P4_m3_9sc"]
            gl = {h: S["GBM"][h]["strata"]["all"]["x_crps_rel_P4_m3_9sc"] for h in hs if int(h) >= 13}
            out["G1"] = dict(stat=dict(h1=g1, long=gl), rule="GBM better at h=1; |GBM vs P4| <= 5% at h >= 13",
                             passed=bool(g1 < 0 and all(abs(v) <= 5.0 for v in gl.values())))
        else:
            out["G1"] = dict(stat=None, rule="GBM arm", passed=None, note="not run: forecaster not frozen")
        gw = sum(S["B_rw_emp"][h]["strata"]["all"]["x_crps_rel_P4_m3_9sc"] > 0 for h in hs)
        out["G2"] = dict(stat=gw, rule="P4 beats RWemp at >= 3/5 horizons", passed=gw >= 3)
        if "C2_9sc_pure_param" in S:
            g3 = float(np.mean([S["C2_9sc_pure_param"][h]["strata"]["all"]["x_crps_rel_P4_m3_9sc"] for h in hs]))
            out["G3"] = dict(stat=g3, rule="|C2 vs P4| <= 2%", passed=abs(g3) <= 2.0)
        else:
            out["G3"] = dict(stat=None, rule="|C2 vs P4| <= 2%", passed=None, note="not adjudicated: C2 not constructible at some origin")
    if e3:
        emp_dep = e3["emp"]["dep_rate"]
        sB = json.loads((Path(res["out_dir"]) / e3["suiteB_file"]).read_text())["panels"][PN]["arms"]
        p4dep = sB["P4_m3_9sc"]["agg"]["dep_rate"]["median"]
        out["H10"] = dict(stat=dict(p4=p4dep, emp=emp_dep, ratio=p4dep / emp_dep if emp_dep else None),
                          rule="ratio in [0.67, 1.5]", passed=bool(emp_dep and 0.67 <= p4dep / emp_dep <= 1.5))
        a3 = e3["extra"]["A3_s2var"]["dep_rate"]["median"]
        p4a = e3["extra"]["P4_m3_9sc_suiteA"]["dep_rate"]["median"]
        out["H11"] = dict(stat=dict(A3=a3, P4_suiteA=p4a), rule="A3 >= P4", passed=bool(a3 >= p4a))
    if e5:
        w = e5.get("s2_wins_base")
        out["H12"] = dict(stat=dict(s2_rel=e5.get("s2_rel"), s2_sd=e5.get("s2_sd"), base_rel=e5.get("base_rel"),
                                    wins=w), rule="S2 beats persistence on >= 3/5 splits", passed=bool(w is not None and w >= 3))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel_dir")
    ap.add_argument("out_dir")
    ap.add_argument("--stage", default="all")
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--skip-hash-check", action="store_true", help="dry runs on development data only")
    a = ap.parse_args()
    t0 = time.time()
    out_dir = Path(a.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    hashes = None if a.skip_hash_check else check_hashes()
    full, lng, sto = load_panel(Path(a.panel_dir))
    K = int(full["K"])
    install_panel(full)
    gbm_mod = None
    if (HERE / "FROZEN_HASHES.json").exists():
        reg = json.loads((HERE / "FROZEN_HASHES.json").read_text())
        if any(k.endswith("gbm_forecaster.py") for k in reg):
            import gbm_forecaster as gbm_mod  # noqa: F811
    res = dict(protocol="PROTOCOL_HN_PROSPECTIVE_2026-12-17.md", K=K, T=int(full["X"].shape[0]),
               B=int(full["X"].shape[1]), hashes=hashes, quick=a.quick, out_dir=str(out_dir),
               model_module=str(cr.__file__), gbm=gbm_mod is not None)
    stages = ["e2", "e3", "e4", "e5"] if a.stage == "all" else a.stage.split(",")
    phi = None
    if "e2" in stages:
        t_s = time.time()
        p_full = cr.estimate_common(full["X"].astype(float), full["R"].astype(float), K=K, floors=full["floors"],
                                    spec_b=None, refine_drift=False)
        phi = float(p_full.phi)
        res["E2"] = e2_stylized(full, sto, K, phi, a.quick)
        res["E2"]["phi_used"] = phi
        res["E2"]["elapsed_s"] = round(time.time() - t_s, 1)
        print(f"E2 done {res['E2']['elapsed_s']}s", flush=True)
        (out_dir / "hn_results.json").write_text(json.dumps(js(res), indent=1))
    if "e3" in stages:
        t_s = time.time()
        res["E3"] = e3_goal1(full, K, out_dir, a.quick)
        res["E3"]["elapsed_s"] = round(time.time() - t_s, 1)
        print(f"E3 done {res['E3']['elapsed_s']}s", flush=True)
        (out_dir / "hn_results.json").write_text(json.dumps(js(res), indent=1))
    if "e4" in stages:
        t_s = time.time()
        res["E4"] = e4_goal2(lng, K, a.quick, gbm_mod)
        res["E4"]["elapsed_s"] = round(time.time() - t_s, 1)
        print(f"E4 done {res['E4']['elapsed_s']}s", flush=True)
        (out_dir / "hn_results.json").write_text(json.dumps(js(res), indent=1))
    if "e5" in stages:
        t_s = time.time()
        res["E5"] = e5_gate(a.quick)
        res["E5"]["elapsed_s"] = round(time.time() - t_s, 1)
        print(f"E5 done {res['E5']['elapsed_s']}s", flush=True)
    res["scores"] = score(js(res))
    res["elapsed_s"] = round(time.time() - t0, 1)
    (out_dir / "hn_results.json").write_text(json.dumps(js(res), indent=1))
    print(json.dumps(js(res["scores"]), indent=1), flush=True)


if __name__ == "__main__":
    main()
