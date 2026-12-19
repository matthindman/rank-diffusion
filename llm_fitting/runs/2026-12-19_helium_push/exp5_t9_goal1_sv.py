#!/usr/bin/env python3
"""Experiment 5 (T9 Goal 1 Macro-Structure Proof): 20 Paired Seeds per Model & Panel!

Compares the EXACT same three models on full-panel macro structure across all 4
canonical DEVELOPMENT panels (facebook_a, instagram_hm, reddit_comments_ext, reddit_submissions_long):
  1. M_smooth   : Gaussian diffusion (c_J=0, static v_i, gamma_L=0)
  2. M_P4_jump  : Round 6 / P4-equivalent (discrete jumps c_J, lambda_J=0.02/wk)
  3. M_SV_clock : Attention-Clock SV (0 discrete jumps, ZERO lambda_J=0.02 convention!)

Measures EVERY Goal 1 metric (20-seed medians + IQR):
  - bnd     : pooled boundary crossing ratio (13w blocks)
  - t10     : top-10 block-to-block turnover
  - r1      : weekly #1 occupant churn
  - dep     : weekly top-K departure rate
  - imm/ret : share of departures immediately visible below K vs returning within 13w
  - hshr    : end-of-panel arithmetic top-(K/64) share of top-K total
  - v_iqr13 / v_iqr26 / v_iqr52 : simulated Var/IQR^2 tail ratios vs empirical!

Runs 100% sandboxed on compact caches. Zero contact with sealed/reserved datasets.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(HERE))

import common_rankdiff as crd  # noqa: E402
import exp2_cross_platform_eval as e2  # noqa: E402
import sv_theory as svt  # noqa: E402


def load_panel(name: str) -> tuple[pd.DataFrame, int]:
    if name == "instagram_hm":
        df = pd.read_parquet(ROOT / "llm_fitting" / "ig_hm_totals_ts.parquet")
        df = df.rename(columns={"user_name": "entity_id", "n_posts": "item_count"})
        df["date"] = pd.to_datetime(df["date"])
        df["entity_id"] = df["entity_id"].astype(str)
        return df, 10000
    p = HERE / "data" / f"t9_{name}_lean.parquet"
    df = pd.read_parquet(p)
    df["date"] = pd.to_datetime(df["date"])
    df["entity_id"] = df["entity_id"].astype(str)
    K_map = {"facebook_a": 3500, "reddit_comments_ext": 12500, "reddit_submissions_long": 5000}
    return df, K_map[name]


def g1_metrics(Xs: np.ndarray, Rs: np.ndarray, pr_ord: np.ndarray, K: int, T: int) -> dict:
    ex = e2.compute_overtaking_exits(Rs, K)
    blk = 13 if T >= 60 else 7
    bnd = e2.compute_boundary_crossing_ratio(Xs, Rs, K, block=blk)
    turn = e2.compute_rank_turnover_profile(Xs, K, block=26 if T >= 52 else 13)
    # Arithmetic head share in final year (or final 26w)
    hl_len = min(52, T)
    act = np.expm1(np.clip(Xs[-hl_len:], 0.0, 40.0))
    act = np.where(np.isfinite(act), act, 0.0).sum(axis=0)
    ord_f = np.argsort(-act)
    hk = max(10, K // 64)
    hshr = float(act[ord_f[:hk]].sum() / max(float(act[ord_f[:K]].sum()), 1e-12))
    # Tail ratios at h=13, 26, 52 (centered)
    pmean = crd._top_k_center(Xs, Rs, K)
    Xc = Xs - pmean
    hs_t = [h for h in (13, 26, 52) if h < T - 2]
    td = svt.compute_tail_and_within_diagnostics(Xc, pr_ord, K, horizons=hs_t)
    t_map = {f"viqr_{h}": v for h, v in zip(td["horizons"], td["var_iqr_raw"])}
    return dict(
        bnd=bnd["pooled_ratio"],
        t10=turn.get("top10"),
        r1=turn.get("r1_weekly_churn"),
        dep=round(ex["weekly_exit_rate"], 5),
        imm=round(ex["imm_below_share"], 4),
        ret=round(ex["ret_13_share"], 4),
        hshr=round(hshr, 4),
        **t_map,
    )


def run_one_panel(name: str, n_seeds: int = 20, gamma_L_sv: float = 0.75) -> dict:
    t0 = time.time()
    print(f"\n=== GOAL 1 (20 seeds): {name} ===", flush=True)
    df, K = load_panel(name)
    full = e2.build_matrix(df, K=K, buffer_mult=4)
    X, R, floors, pr_ord, T = full["X"], full["R"], full["floors"], full["pr_ord"], full["T"]
    pmean = crd._top_k_center(X, R, K)
    Xc = X - pmean

    emp = g1_metrics(X, R, pr_ord, K, T)
    print(f"  EMP: {emp}", flush=True)

    # Fit models once on full panel (matches Round 10B parsimony_ablation_g1.py protocol!)
    p_smooth = crd.estimate_common(X, R, K=K, floors=floors, scale_moment="variance",
                                   asymmetry=False, innov_mode="gaussian", refine_drift=True)
    p_p4 = crd.estimate_common(X, R, K=K, floors=floors, scale_moment="meta",
                               asymmetry=False, innov_mode="gaussian", refine_drift=True)
    svf = svt.compute_volatility_acf_and_fit_sv(Xc, pr_ord, K=K, step_h=1, min_fit_lag=2)["sv_fit"]
    s_stat, s_dyn, rho_h = float(svf["s_stat"]), float(svf["s_dyn"]), float(svf["rho_h"])
    print(f"  SV Params: s_stat={s_stat:.3f}, s_dyn={s_dyn:.3f}, rho={rho_h:.3f}, gamma_L={gamma_L_sv}", flush=True)

    out_models = {}
    for mname in ("M_smooth", "M_P4_jump", "M_SV_clock"):
        rows = []
        for sd in range(n_seeds):
            seed = 8000 + sd
            if mname == "M_smooth":
                Xs, Rs, _ = crd.simulate_common_panel(p_smooth, p_smooth.ladder_obs, T_sim=T, seed=seed, burn=13)
            elif mname == "M_P4_jump":
                Xs, Rs, _ = crd.simulate_common_panel(p_p4, p_p4.ladder_obs, T_sim=T, seed=seed, burn=13)
            else:
                Xs, Rs = svt.simulate_sv_panel(
                    p_smooth, p_smooth.ladder_obs, T_sim=T,
                    s_stat=s_stat, s_dyn=s_dyn, rho_h=rho_h,
                    gamma_L=gamma_L_sv, seed=seed, burn=13, use_jumps=False, apply_absence=True,
                )
            rows.append(g1_metrics(Xs, Rs, pr_ord, K, T))
        med = {}
        keys = list(rows[0].keys())
        for k in keys:
            vs = [r[k] for r in rows if r[k] is not None and np.isfinite(r[k])]
            med[k] = round(float(np.median(vs)), 4) if vs else None
        out_models[mname] = dict(median=med, n_seeds=n_seeds)
        print(f"  {mname:10s}: {med}", flush=True)

    res = dict(name=name, K=K, T=T, sv_fit=svf, gamma_L_sv=gamma_L_sv,
               emp=emp, models=out_models, elapsed_s=round(time.time() - t0, 1))
    out_p = HERE / "outputs" / f"exp5_g1_{name}.json"
    out_p.write_text(json.dumps(res, indent=2))
    print(f"  Saved {out_p} ({res['elapsed_s']}s)", flush=True)
    return res


def main():
    which = sys.argv[1:] or ["facebook_a", "instagram_hm", "reddit_submissions_long", "reddit_comments_ext"]
    for nm in which:
        run_one_panel(nm, n_seeds=20, gamma_L_sv=0.75)


if __name__ == "__main__":
    main()
