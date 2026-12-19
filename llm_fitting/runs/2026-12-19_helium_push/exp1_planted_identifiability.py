#!/usr/bin/env python3
"""Experiment 1: Planted-World Identifiability Matrix (Zero Ambiguity).

Tests 4 clean synthetic worlds (K=2,000, N=6,000, T=208 weeks, 3 seeds each),
all matched to realistic platform parameters:
  W1_static_gauss : Pure Gaussian diffusion + static temperament v_i (gamma_L=0), NO jumps, NO SV
  W2_discrete_jump: Gaussian diffusion + discrete Poisson jumps (lam=0.02/wk, c_J=0.008) + static v_i, NO SV
  W3_pure_sv      : Pure Attention-Clock SV (s_stat=0.55, s_dyn=0.65, rho_h=0.88, gamma_L=1.0), NO jumps!
  W4_static_gL1   : Pure Gaussian + strong static v_i scaling lasting variance (s_stat=0.70, gamma_L=1.0), NO jumps, NO SV

On EVERY world, runs:
  1. Our closed-form SV moment estimator (s_stat, s_dyn, rho_h) from 4*Cov(log|r_t|, log|r_{t+k}|)
  2. Non-parametric tail ratio Var/IQR^2(h=1,4,13,26,52) + out-of-block within-outlet share
  3. Volatility clustering ACF C_abs(1,4,13,26)
  4. P4's discrete-jump estimator (c_J, gap_band) from common_rankdiff.estimate_common()
  5. Exact closed-form theoretical excess kurtosis check (verifies sv_theory.py formulas!)

Saves outputs/exp1_identifiability.json.
"""
from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(HERE))

import common_rankdiff as crd  # noqa: E402
import sv_theory as svt  # noqa: E402


def make_base_params(K: int = 2000, N: int = 6000) -> crd.CommonParams:
    z_K = math.log((K - 0.5) / N)
    # Realistic Zipf-like smooth starting ladder: L(r) = 12 - 1.15 * log(r)
    ranks = np.arange(1, N + 1, dtype=float)
    L_K = 12.0 - 1.15 * math.log(K)
    drift_z = np.linspace(math.log(0.5 / N), 0.0, 12)
    # Small downward drift balancing crossing gain
    drift_g = np.full_like(drift_z, -0.002)
    return crd.CommonParams(
        sigma_L0=0.060, beta=0.0,
        phi=0.60, a_xi=-2.30, b_xi=0.25,
        a_obs=-2.60, b_obs=0.25,
        s_vol=0.60, gamma_L=0.0,
        a_abs=-9.0, b_abs=0.0,
        lam_exit=0.0,
        K=K, N=N, L_K=L_K, z_K=z_K,
        u_lo=-4.0, u_hi=8.0,
        drift_z=drift_z, drift_g=drift_g,
        bottom_pool=np.full(200, L_K - 1.2),
        innov_pool=np.random.default_rng(0).standard_normal(4096),
        ladder_obs=make_L0(N),
        innov_mode="gaussian",
        jump_lam=0.0, jump_c=0.0, jump_dist="gaussian",
    )


def make_L0(N: int = 6000) -> np.ndarray:
    ranks = np.arange(1, N + 1, dtype=float)
    return 12.0 - 1.15 * np.log(ranks)


def run_one_world(name: str, cfg: dict, seeds: list[int], T_sim: int = 208) -> dict:
    p_base = make_base_params(K=2000, N=6000)
    if cfg.get("use_jumps"):
        p_base.jump_lam = cfg["jump_lam"]
        p_base.jump_c = cfg["jump_c"]
    L0 = make_L0(p_base.N)

    seed_rows = []
    for sd in seeds:
        Xs, Rs = svt.simulate_sv_panel(
            p_base, L0, T_sim=T_sim,
            s_stat=cfg["s_stat"], s_dyn=cfg["s_dyn"], rho_h=cfg["rho_h"],
            gamma_L=cfg["gamma_L"], seed=sd, burn=26,
            use_jumps=cfg.get("use_jumps", False),
            apply_absence=False,
        )
        # Center weekly and compute permanent ranks
        pmean = crd._top_k_center(Xs, Rs, p_base.K)
        Xc = Xs - pmean
        floors = np.sum(np.isfinite(Rs), axis=1).astype(float) + 1.0
        pen = np.where(np.isfinite(Rs), Rs, floors[:, None])
        rperm = np.mean(pen, axis=0)
        pr_ord = np.empty(p_base.N, dtype=float)
        pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, p_base.N + 1)

        tail = svt.compute_tail_and_within_diagnostics(Xc, pr_ord, p_base.K, horizons=[1, 4, 13, 26, 52])
        acf = svt.compute_volatility_acf_and_fit_sv(Xc, pr_ord, p_base.K, step_h=1, min_fit_lag=2)

        # Also run P4/R6 jump estimator directly on this synthetic panel!
        p_fit = crd.estimate_common(
            Xs, Rs, K=p_base.K, scale_moment="meta", asymmetry=False, innov_mode="gaussian",
            refine_drift=False,
        )
        jdiag = (p_fit.diag or {}).get("jumps", {}) or {}
        gb_raw = jdiag.get("gap_band", None)
        gb_val = float(np.nanmedian(gb_raw)) if isinstance(gb_raw, (list, np.ndarray)) and len(gb_raw) else (float(gb_raw) if gb_raw is not None else np.nan)
        seed_rows.append(dict(
            seed=sd,
            tail=tail,
            acf_sv=acf,
            p4_sL0=round(float(p_fit.sigma_L0), 5),
            p4_jump_lam=round(float(p_fit.jump_lam), 5),
            p4_jump_c=round(float(p_fit.jump_c), 6),
            p4_gap_band=round(gb_val, 4) if np.isfinite(gb_val) else None,
            p4_jumps_active=bool(p_fit.jump_c > 0.0),
            p4_s_vol=round(float(p_fit.s_vol), 4),
        ))

    # Aggregate means across seeds
    def mean_key(fn):
        vals = [fn(r) for r in seed_rows]
        vals = [v for v in vals if v is not None and np.isfinite(v)]
        return round(float(np.mean(vals)), 4) if vals else None

    hs = [1, 4, 13, 26, 52]
    summary = dict(
        truth=cfg,
        sv_est_s_stat=mean_key(lambda r: r["acf_sv"]["sv_fit"]["s_stat"]),
        sv_est_s_dyn=mean_key(lambda r: r["acf_sv"]["sv_fit"]["s_dyn"]),
        sv_est_rho_h=mean_key(lambda r: r["acf_sv"]["sv_fit"]["rho_h"]),
        sv_est_half_life_w=mean_key(lambda r: r["acf_sv"]["sv_fit"]["half_life_w"]),
        sv_est_dyn_share=mean_key(lambda r: r["acf_sv"]["sv_fit"]["dyn_share"]),
        sv_mse_reduction_pct=mean_key(lambda r: r["acf_sv"]["sv_fit"]["mse_reduction_pct"]),
        c_abs_lag1=mean_key(lambda r: r["acf_sv"]["c_abs"][0] if r["acf_sv"]["c_abs"] else None),
        c_abs_lag4=mean_key(lambda r: r["acf_sv"]["c_abs"][3] if len(r["acf_sv"]["c_abs"]) > 3 else None),
        split_half_ratio=mean_key(lambda r: r["acf_sv"]["split_half_ratio"]),
        var_iqr_by_h={str(h): mean_key(lambda r, i=i: r["tail"]["var_iqr_raw"][i]) for i, h in enumerate(hs)},
        var_iqr_within_by_h={str(h): mean_key(lambda r, i=i: r["tail"]["var_iqr_within_oob"][i]) for i, h in enumerate(hs)},
        within_share_h13=mean_key(lambda r: r["tail"]["within_share_excess"][2]),
        within_share_h52=mean_key(lambda r: r["tail"]["within_share_excess"][4]),
        p4_jumps_fired_frac=round(float(np.mean([r["p4_jumps_active"] for r in seed_rows])), 3),
        p4_jump_c_mean=mean_key(lambda r: r["p4_jump_c"]),
        p4_gap_band_mean=mean_key(lambda r: r["p4_gap_band"]),
        p4_s_vol_mean=mean_key(lambda r: r["p4_s_vol"]),
        seeds=seed_rows,
    )
    print(f"=== {name} ===")
    print(f"  TRUTH: s_stat={cfg['s_stat']}, s_dyn={cfg['s_dyn']}, rho_h={cfg['rho_h']}, gL={cfg['gamma_L']}, jumps={cfg.get('use_jumps', False)}")
    print(f"  SV EST: s_stat={summary['sv_est_s_stat']}, s_dyn={summary['sv_est_s_dyn']}, rho_h={summary['sv_est_rho_h']} (hl={summary['sv_est_half_life_w']}w, dyn_sh={summary['sv_est_dyn_share']}, MSE-{summary['sv_mse_reduction_pct']}%)")
    print(f"  ACF |r|: lag1={summary['c_abs_lag1']}, lag4={summary['c_abs_lag4']}, split_half={summary['split_half_ratio']}")
    print(f"  Var/IQR^2 raw:    {summary['var_iqr_by_h']}")
    print(f"  Var/IQR^2 within: {summary['var_iqr_within_by_h']}  (share h13={summary['within_share_h13']}, h52={summary['within_share_h52']})")
    print(f"  P4 JUMP EST: fired={summary['p4_jumps_fired_frac']}, c_J={summary['p4_jump_c_mean']}, gap_band={summary['p4_gap_band_mean']}, s_vol={summary['p4_s_vol_mean']}", flush=True)
    return summary


def verify_exact_kurtosis_identity() -> dict:
    """Numerical check of exact_sv_excess_kurtosis() against 500,000 exact draws."""
    hs = np.array([1, 4, 13, 26, 52])
    s_stat, s_dyn, rho_h, gL = 0.50, 0.70, 0.85, 1.0
    th_k4 = svt.exact_sv_excess_kurtosis(hs, s_dyn=s_dyn, rho_h=rho_h, s_stat=s_stat, gamma_L=gL)
    # Independent MC check
    n_mc = 400_000
    rng = np.random.default_rng(999)
    h_st = s_dyn * rng.standard_normal(n_mc)
    in_sd = s_dyn * math.sqrt(1.0 - rho_h ** 2)
    lv = -0.5 * (gL * s_stat) ** 2 + (gL * s_stat) * rng.standard_normal(n_mc)
    v_mult = np.exp(lv)
    L_cum = np.zeros(n_mc)
    mc_k4 = []
    for t in range(1, int(hs.max()) + 1):
        h_st = rho_h * h_st + in_sd * rng.standard_normal(n_mc)
        u = np.exp(-0.5 * s_dyn ** 2 + h_st)
        L_cum += np.sqrt(v_mult * u) * rng.standard_normal(n_mc)
        if t in hs:
            v2 = float(np.mean(L_cum ** 2))
            v4 = float(np.mean(L_cum ** 4))
            mc_k4.append(v4 / (v2 ** 2) - 3.0)
    out = dict(
        horizons=hs.tolist(),
        theory_k4=[round(float(x), 4) for x in th_k4],
        mc_k4=[round(float(x), 4) for x in mc_k4],
        max_rel_err_pct=round(float(np.max(np.abs(np.array(mc_k4) - th_k4) / np.maximum(th_k4, 1e-6)) * 100), 2),
    )
    print(f"Exact SV Kurtosis Identity check: theory={out['theory_k4']} vs MC={out['mc_k4']} (max rel err {out['max_rel_err_pct']}%)", flush=True)
    return out


def main():
    t0 = time.time()
    ident_check = verify_exact_kurtosis_identity()
    worlds = {
        "W1_static_gauss": dict(s_stat=0.60, s_dyn=0.0, rho_h=0.0, gamma_L=0.0, use_jumps=False),
        "W2_discrete_jump": dict(s_stat=0.60, s_dyn=0.0, rho_h=0.0, gamma_L=0.0, use_jumps=True, jump_lam=0.02, jump_c=0.012),
        "W3_pure_sv": dict(s_stat=0.55, s_dyn=0.75, rho_h=0.88, gamma_L=1.0, use_jumps=False),
        "W4_static_gL1": dict(s_stat=0.70, s_dyn=0.0, rho_h=0.0, gamma_L=1.0, use_jumps=False),
    }
    res = {"kurtosis_identity_check": ident_check, "worlds": {}}
    for wname, cfg in worlds.items():
        res["worlds"][wname] = run_one_world(wname, cfg, seeds=[101, 102, 103])
    out_path = HERE / "outputs" / "exp1_identifiability.json"
    out_path.write_text(json.dumps(res, indent=2))
    print(f"Saved {out_path} in {time.time() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
