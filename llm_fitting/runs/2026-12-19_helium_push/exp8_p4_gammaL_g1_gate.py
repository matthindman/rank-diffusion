#!/usr/bin/env python3
"""Experiment 8: Complete the zero-extra-parameter gamma_L in {0.0, 0.5, 1.0}
Goal 1 (20 paired seeds) + Exact Frozen Gate v1 table on all 4 flagship panels
(facebook_a, instagram_hm, reddit_submissions_long, reddit_comments_ext),
completing the exact head-to-head alongside exp7's Goal 2 + SV results!

Also computes unbiased (lagged-rank, min_fit_lag=4) N vs E Attention-Clock
decomposition on facebook_a, reddit_comments_ext, and reddit_submissions_long.
"""
from __future__ import annotations

import copy
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model" / "round10_council"))
sys.path.insert(0, str(ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model"))
sys.path.insert(0, str(HERE))

import common_rankdiff as crd  # noqa: E402
import exp1b_sv_bias_fix as e1b  # noqa: E402
import exp2_cross_platform_eval as e2  # noqa: E402
import exp5_t9_goal1_sv as e5  # noqa: E402
import exp7_true_p4_vs_sv_t9 as e7  # noqa: E402
import rankdiff_kalman as rk  # noqa: E402
import round3_frozen_gate as r3g  # noqa: E402


def run_ne_unbiased() -> dict:
    out = {}
    for nm, K in [("facebook_a", 3500), ("reddit_comments_ext", 12500), ("reddit_submissions_long", 5000)]:
        df = pd.read_parquet(HERE / "data" / f"t9_{nm}_lean.parquet")
        df["date"] = pd.to_datetime(df["date"]); df["entity_id"] = df["entity_id"].astype(str)
        full = e2.build_matrix(df, K=K, buffer_mult=4, count_col="item_count")
        X, R, C, pr_ord = full["X"], full["R"], full["C_item"], full["pr_ord"]
        lN = np.where(np.isfinite(X) & np.isfinite(C) & (C > 0), np.log1p(np.maximum(C, 0.0)), np.nan)
        lE = np.where(np.isfinite(lN), X - lN, np.nan)
        out[nm] = {}
        for tag, mat in [("total_X", X), ("items_N", lN), ("reach_E", lE)]:
            mc = mat - np.nanmedian(np.where(pr_ord[None, :] <= K, mat, np.nan), axis=1, keepdims=True)
            sv4 = e1b.compute_sv_unbiased(mc, R, pr_ord, K, min_fit_lag=4, mode="lagged_rank")["sv_fit"]
            out[nm][tag] = sv4
            print(f"UNBIASED N/E [{nm:23s} | {tag:7s}]: s_stat={sv4['s_stat']:.3f}, s_dyn={sv4['s_dyn']:.3f}, rho={sv4['rho_h']:.3f}, hl={sv4['half_life_w']}w, dyn_sh={sv4['dyn_share']:.2f}, R2={sv4['fit_r2']:.3f}", flush=True)
    return out


def run_gammaL_g1_and_gate(name: str) -> dict:
    t0 = time.time()
    df, K = e5.load_panel(name)
    full = e2.build_matrix(df, K=K, buffer_mult=4)
    X, R, fl, pr_ord, T = full["X"], full["R"], full["floors"], full["pr_ord"], full["T"]
    suite = e7.fit_p4_suite(X, R, K, fl)
    emp = e5.g1_metrics(X, R, pr_ord, K, T)

    g1 = {"emp": emp, "models": {}}
    print(f"\n=== EXP8 GAMMA_L G1 (20 seeds): {name} ===", flush=True)
    for mn, gL in [("P4_gL0.0", 0.0), ("P4_gL0.5", 0.5), ("P4_gL1.0", 1.0)]:
        pm = copy.deepcopy(suite["P4_m3_9sc"])
        pm.gamma_L = gL
        rows = []
        for sd in range(20):
            Xs, Rs, _ = crd.simulate_common_panel(pm, pm.ladder_obs, T_sim=T, seed=9000 + sd, burn=13)
            rows.append(e5.g1_metrics(Xs, Rs, pr_ord, K, T))
        med = {k: round(float(np.median([r[k] for r in rows if r[k] is not None and np.isfinite(r[k])])), 4)
               if any(r[k] is not None and np.isfinite(r[k]) for r in rows) else None
               for k in rows[0].keys()}
        g1["models"][mn] = med
        print(f"  G1 {mn}: {med}", flush=True)

    # Gate v1 specifically for P4_gL1.0 (P4_gL0.0 and P4_gL0.5 are already in exp7!)
    g_origins, T_te = rk._gate_windows(T, n_splits=5)
    hors = [h for h in (1, 4, 13) if h < T_te]
    keys_g = [f"dRank{h}" for h in hors] + ["RACF1"] + [f"coll{c}" for c in (1, 5, 20)]
    errs_10, errs_base, wins_10 = [], [], 0
    for si, t0_cut in enumerate(g_origins):
        X_tr, R_tr, fl_tr = X[:t0_cut], R[:t0_cut], fl[:t0_cut]
        R_te = R[t0_cut:t0_cut + T_te]
        if not hors or R_te.shape[0] < T_te:
            continue
        s_tr = e7.fit_p4_suite(X_tr, R_tr, K, fl_tr)
        pm = s_tr["P4_gL10"]
        d_emp, r_emp, c_emp = r3g.emp_dist_from_R(R_te, hors)
        m_emp = rk._moments(d_emp, r_emp, c_emp, hors)
        d_b, r_b, c_b = r3g.emp_dist_from_R(R_tr, hors)
        m_b = rk._moments(d_b, r_b, c_b, hors)
        kk = [k for k in keys_g if np.isfinite(m_emp.get(k, np.nan)) and abs(m_emp[k]) >= rk.MOM_FLOOR]
        def rel_err(ms):
            vals = [abs(ms[k] - m_emp[k]) / max(abs(m_emp[k]), 1e-6) for k in kk if np.isfinite(ms.get(k, np.nan))]
            return float(np.mean(vals)) if vals else np.nan
        eb = rel_err(m_b)
        filt = crd.filter_endpoints(X_tr, R_tr, pm, floors_tr=fl_tr)
        ds, rs, cs = r3g.sim_dist_common(filt, pm, T_te, hors, reps=20, seed_offset=5000 + 100 * si)
        er = rel_err(rk._moments(ds, rs, cs, hors))
        errs_base.append(eb); errs_10.append(er)
        if np.isfinite(er) and np.isfinite(eb) and er < eb:
            wins_10 += 1
    gate10 = dict(base_mean=round(float(np.nanmean(errs_base)), 4),
                  P4_gL10_mean=round(float(np.nanmean(errs_10)), 4),
                  P4_gL10_sd=round(float(np.nanstd(errs_10)), 4),
                  wins_vs_base=wins_10, n_splits=len(errs_10))
    print(f"  GATE P4_gL1.0 {name}: {gate10} ({time.time()-t0:.1f}s)", flush=True)
    return dict(name=name, goal1=g1, gate_gL10=gate10)


def main():
    t0 = time.time()
    ne_p = HERE / "outputs" / "exp8_ne_unbiased.json"
    ne_data = json.loads(ne_p.read_text()) if ne_p.exists() else run_ne_unbiased()
    out = {"ne_unbiased_clock": ne_data, "panels": {}}
    for nm in ["facebook_a", "instagram_hm", "reddit_submissions_long", "reddit_comments_ext"]:
        out["panels"][nm] = run_gammaL_g1_and_gate(nm)
    p = HERE / "outputs" / "exp8_p4_gammaL_and_ne.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} in {time.time()-t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
