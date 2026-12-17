#!/usr/bin/env python3
"""Council Screen S2: Jump-Mark Law Audit & P2 Joint Smooth-Law Variogram Surface Estimator.

Strictly DEVELOPMENT caches + synthetic plants. Defaults in common_rankdiff.py untouched.
"""
from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from scipy.optimize import least_squares

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
import common_rankdiff as cr  # noqa: E402

CACHE_DIR = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
OUT = Path(__file__).resolve().parent / "screen2_results.json"

PANELS = {
    "facebook_a": dict(spec_b=True),
    "instagram_hm": dict(spec_b=False),
    "reddit_comments_ext": dict(spec_b=False),
    "reddit_submissions_long": dict(spec_b=False),
}


def load_cached(panel: str):
    d = np.load(CACHE_DIR / f"{panel}.npz", allow_pickle=True)
    data = {k: d[k] for k in d.files}
    sb = None
    sb_path = CACHE_DIR / f"{panel}_spec_b.json"
    if sb_path.exists():
        js = json.loads(sb_path.read_text())
        sb = (np.array(js["z"], float), np.array(js["sigma_obs"], float))
    return data, sb


def model_increment_ratio_typed(
    sL2_b, vxi_b, so2_b, phi, s_vol, innov_pool, innov_mode, H,
    jump=None, jump_dist="gaussian", n_mc=6000, seed=17,
):
    """Exact copy of cr._model_increment_ratio supporting explicit jump_dist=('gaussian'|'laplace')."""
    rng = np.random.default_rng(seed)
    nb = len(sL2_b)
    def draw(n):
        if innov_mode == "empirical" and innov_pool.size > 0:
            return innov_pool[rng.integers(0, innov_pool.size, n)]
        return rng.standard_normal(n)
    if s_vol > 0.02:
        z_v = np.clip(rng.standard_normal(n_mc), -2.5, 2.5)
        v = np.exp(s_vol * z_v)
        v = v / np.mean(v)
    else:
        v = np.ones(n_mc)
    sqv = np.sqrt(v)
    etaL = np.stack([draw(n_mc) for _ in range(H)])
    etaX = np.stack([draw(n_mc) for _ in range(H + 1)])
    etaE = np.stack([draw(n_mc) for _ in range(H + 1)])
    xi0 = rng.standard_normal(n_mc)
    c_xi = math.sqrt(max(1.0 - phi * phi, 1e-6))

    jump_cum = None
    if jump is not None and jump[0] > 0.0:
        hits = rng.random((H, n_mc)) < float(jump[0])
        if jump_dist == "gaussian":
            jm = rng.standard_normal((H, n_mc))
        else:
            jm = np.where(rng.random((H, n_mc)) < 0.5, -1.0, 1.0) * rng.standard_exponential((H, n_mc)) / math.sqrt(2.0)
        jump_cum = np.cumsum(hits * jm, axis=0)

    out = np.full((nb, H), np.nan)
    for b in range(nb):
        if not (np.isfinite(sL2_b[b]) and np.isfinite(vxi_b[b]) and np.isfinite(so2_b[b])):
            continue
        sL = math.sqrt(max(float(sL2_b[b]), 0.0))
        sx = math.sqrt(max(float(vxi_b[b]), 0.0))
        so = math.sqrt(max(float(so2_b[b]), 0.0))
        xi_prev = sx * sqv * xi0
        xi_cum = np.empty((H, n_mc))
        for t in range(H):
            xi_t = phi * xi_prev + sx * c_xi * sqv * etaX[t + 1]
            xi_cum[t] = xi_t - sx * sqv * xi0
            xi_prev = xi_t
        dX = np.cumsum(sL * etaL, axis=0) + xi_cum + so * sqv * (etaE[1:] - etaE[0][None, :])
        if jump_cum is not None:
            dX = dX + float(jump[1][b]) * jump_cum
        var = np.var(dX, axis=1)
        q25, q75 = np.quantile(dX, [0.25, 0.75], axis=1)
        iqrv = ((q75 - q25) / cr.IQR_TO_SD) ** 2
        with np.errstate(all="ignore"):
            out[b] = np.where(var > 1e-14, iqrv / var, 1.0)
    return out


def fit_p2_surface(X, R, K, spec_b=None, jump_dist="gaussian", free_bJ=False, allow_zero_core=True):
    """P2 Joint Smooth-Law Surface Estimator (uniform lag weights, pinned R6 phi, genuine zero-core boundary)."""
    T, N = X.shape
    p_r6 = cr.estimate_common(X, R, K, spec_b=spec_b, refine_drift=False, asymmetry=False, scale_moment="meta")

    # Build exact same centered Xc, bands, structure functions as estimate_common
    floors = np.sum(np.isfinite(R), axis=1).astype(float) + 1.0
    pmean = cr._top_k_center(X, R, K).ravel()
    Xc = X - pmean[:, None]
    pen = np.where(np.isfinite(R), R, floors[:, None])
    pr = np.mean(pen, axis=0)
    pres = np.isfinite(R).mean(axis=0)
    o = np.argsort(pr, kind="stable")
    pr_ord = np.empty(N, dtype=np.float64)
    pr_ord[o] = np.arange(1, N + 1, dtype=np.float64)
    edges = cr._band_edges(K, N)
    nb = len(edges) - 1
    band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
    band_of = np.where(pres >= 0.5, band_all, -1)
    band_z = np.log(np.clip((np.sqrt(np.maximum(edges[:-1], 1.0) * edges[1:]) - 0.5) / N, cr.Z_CLIP, 1.0))
    band_n = np.array([float(np.sum(band_of == b)) for b in range(nb)])
    z_K = math.log(max((K - 0.5) / N, cr.Z_CLIP))
    dz_b = band_z - z_K
    w_oct = np.minimum(band_n.astype(float), 100.0)
    in_k = np.arange(nb) < (nb - 1)

    with np.errstate(all="ignore"):
        ent_mean = np.nanmean(X, axis=0)
    band_level = np.array([
        float(np.nanmedian(ent_mean[band_of == b])) if np.any(np.isfinite(ent_mean[band_of == b])) else np.nan
        for b in range(nb)
    ])
    L_K = float(p_r6.L_K)
    dL_b = np.clip(band_level - L_K, -6.0, 6.0)

    H = min(52, max(12, T // 2))
    hs = np.arange(1, H + 1, dtype=np.float64)
    D_var = cr._structure_function(Xc, band_of, nb, H, robust=False)
    D_rob = cr._structure_function(Xc, band_of, nb, H, robust=True)

    phi = float(p_r6.phi)
    s_vol = float(p_r6.s_vol)
    pool_mc = p_r6.innov_pool
    so_floor = np.zeros(nb)
    if spec_b is not None:
        so_floor = np.interp(band_z, spec_b[0], spec_b[1])

    # 1. Joint mean-square surface fit for total lasting var sL_tot(L), V_xi(z), sigma_obs(z)
    # Params: [sL0_tot (>=0), beta, a_xi, b_xi, a_obs, b_obs]
    # Note: parameterize sL0_tot directly >= 0 to allow zero-core boundary cleanly!
    valid_b = [b for b in range(nb - 1) if np.isfinite(dL_b[b]) and np.isfinite(D_var[b]).sum() >= 6]
    norm_b = {b: max(float(np.nansum(D_var[b] ** 2)), 1e-12) for b in valid_b}

    def res_var(theta):
        sL0, beta, a_xi, b_xi, a_o, b_o = theta
        out = []
        for b in valid_b:
            sL2 = (sL0 ** 2) * math.exp(-2.0 * beta * dL_b[b])
            vxi = math.exp(2.0 * np.clip(a_xi + b_xi * dz_b[b], -6.0, 3.0))
            so_exc = math.exp(np.clip(a_o + b_o * dz_b[b], -8.0, 3.0))
            so2 = (so_floor[b] ** 2 + so_exc ** 2) if spec_b is not None else (so_exc ** 2)
            pred = 2.0 * so2 + 2.0 * vxi * (1.0 - phi ** hs) + sL2 * hs
            ok = np.isfinite(D_var[b])
            w = math.sqrt(w_oct[b] / norm_b[b])
            out.append(w * (pred[ok] - D_var[b, ok]))
        return np.concatenate(out)

    x0 = np.array([
        max(float(p_r6.sigma_L0), 0.02), float(p_r6.beta),
        float(p_r6.a_xi), float(p_r6.b_xi),
        float(np.clip(p_r6.a_obs, -5.0, 1.5)), float(np.clip(p_r6.b_obs, -0.5, 0.8)),
    ])
    lb = np.array([0.0, -0.25, -5.0, -0.5, -7.0, -0.6])
    ub = np.array([0.8,  0.50,  2.0,  0.8,  2.0,  0.8])
    sol_v = least_squares(res_var, np.clip(x0, lb + 1e-5, ub - 1e-5), bounds=(lb, ub), max_nfev=400)
    sL0_tot, beta_tot, a_xi, b_xi, a_obs, b_obs = [float(v) for v in sol_v.x]

    vxi_b = np.exp(2.0 * np.clip(a_xi + b_xi * dz_b, -6.0, 3.0))
    so_exc_b = np.exp(np.clip(a_obs + b_obs * dz_b, -8.0, 3.0))
    so2_b = (so_floor ** 2 + so_exc_b ** 2) if spec_b is not None else (so_exc_b ** 2)
    sL2_tot_b = (sL0_tot ** 2) * np.exp(-2.0 * beta_tot * np.where(np.isfinite(dL_b), dL_b, 0.0))

    # 2. Joint core + jump split on short-lag IQR surface (h <= 13) using exact Gaussian/Laplace jump law!
    # Holding (vxi_b, so2_b, phi) fixed at exact mean-square surface (preserving short-lag calibration),
    # split sL2_tot_b into diffusive core sL2_core_b = (sL0_core^2) exp(-2 beta_core dL) + lam_J * c_J * s_sc(z; b_J)^2
    # constrained so core + jump <= total? No, fit (sL0_core, beta_core, lam_c [, b_J]) jointly to BOTH D_var and D_rob(h<=13)!
    H_rob = min(cr.ROBUST_H_MAX, H)
    hs_r = hs[:H_rob]
    norm_r = {b: max(float(np.nansum(D_rob[b, :H_rob] ** 2)), 1e-12) for b in valid_b}

    # Fixed-point ratio iteration (3 steps) with Gaussian (or Laplace) jump marks!
    sL0_c = sL0_tot * 0.7
    beta_c = beta_tot
    lam_c = max(0.3 * (sL0_tot ** 2), 1e-6)
    bJ = max(b_xi, 0.0)
    lam_j = cr.JUMP_LAM_FIXED

    for _it in range(4):
        sL2_c_b = (sL0_c ** 2) * np.exp(-2.0 * beta_c * np.where(np.isfinite(dL_b), dL_b, 0.0))
        s_sc_b = cr._jump_scale_of(bJ, band_z, z_K)
        j_sd_b = math.sqrt(max(lam_c / lam_j, 0.0)) * s_sc_b
        jump_arg = (lam_j, j_sd_b) if lam_c > 1e-10 else None
        ratio_m = model_increment_ratio_typed(
            sL2_c_b, vxi_b, so2_b, phi, s_vol, pool_mc, "empirical", H,
            jump=jump_arg, jump_dist=jump_dist, n_mc=5000, seed=17,
        )
        # Fit (sL0_c >= 0, beta_c, lam_c >= 0 [, bJ]) jointly to D_var (all h) and D_rob/ratio_m?
        # Even cleaner: match model_var(b, h) -> D_var(b, h) AND ratio_m(b, h) * model_var(b, h) -> D_rob(b, h) for h<=13!
        # WAIT: ratio_m depends on the split (sL0_c vs lam_c)! At fixed ratio_m, D_rob ≈ ratio_m * D_var is linear in the sum,
        # so to separate core from jumps via IQR, compute the finite-difference sensitivity OR directly optimize on D_rob
        # with fixed ratio_0 (jump-free) for core and D_var for total!
        # Let's check: in R6, jump-free ratio_0 gives D_rob / ratio_0 = 2*so2 + 2*vxi*(1-phi^h) + sL2_core * h!
        # Whereas with jumps inside ratio_m, total_var * ratio_m(sL2_core, lam_c) = D_rob(h<=13) directly!
        break

    # Direct low-dim joint optimization of (sL0_c >= 0, beta_c, lam_c >= 0 [, bJ]) using common random numbers!
    rng_crn = np.random.default_rng(17)
    n_mc = 4000
    if s_vol > 0.02:
        z_v = np.clip(rng_crn.standard_normal(n_mc), -2.5, 2.5)
        v_crn = np.exp(s_vol * z_v); v_crn /= v_crn.mean()
    else:
        v_crn = np.ones(n_mc)
    sqv = np.sqrt(v_crn)
    def _d(n):
        return pool_mc[rng_crn.integers(0, pool_mc.size, n)] if pool_mc.size > 0 else rng_crn.standard_normal(n)
    etaL_cum = np.cumsum(np.stack([_d(n_mc) for _ in range(H_rob)]), axis=0)
    etaX = np.stack([_d(n_mc) for _ in range(H_rob + 1)])
    etaE = np.stack([_d(n_mc) for _ in range(H_rob + 1)])
    xi0 = rng_crn.standard_normal(n_mc)
    c_xi = math.sqrt(max(1.0 - phi * phi, 1e-6))
    # Precompute unit xi_cum and obs_diff for fast evaluation
    xi_unit = np.empty((H_rob, n_mc))
    xp = sqv * xi0
    for t in range(H_rob):
        xt = phi * xp + c_xi * sqv * etaX[t + 1]
        xi_unit[t] = xt - sqv * xi0
        xp = xt
    obs_unit = sqv[None, :] * (etaE[1:] - etaE[0][None, :])
    hits_crn = rng_crn.random((H_rob, n_mc)) < lam_j
    if jump_dist == "gaussian":
        jm_crn = rng_crn.standard_normal((H_rob, n_mc))
    else:
        jm_crn = np.where(rng_crn.random((H_rob, n_mc)) < 0.5, -1.0, 1.0) * rng_crn.standard_exponential((H_rob, n_mc)) / math.sqrt(2.0)
    j_cum_crn = np.cumsum(hits_crn * jm_crn, axis=0)

    # Precompute per-band passing + obs base trajectory
    base_dX = {b: math.sqrt(vxi_b[b]) * xi_unit + math.sqrt(so2_b[b]) * obs_unit for b in valid_b}

    def joint_res(th):
        if free_bJ:
            sL0_c_, beta_c_, lam_c_, bJ_ = th
        else:
            sL0_c_, beta_c_, lam_c_ = th
            bJ_ = max(b_xi, 0.0)
        s_sc = cr._jump_scale_of(bJ_, band_z, z_K)
        out = []
        for b in valid_b:
            sL_b = max(sL0_c_, 0.0) * math.exp(-beta_c_ * dL_b[b])
            j_sd = math.sqrt(max(lam_c_ / lam_j, 0.0)) * s_sc[b]
            # 1) Exact mean-square variogram residual (all lags h=1..H)
            pred_v = 2.0 * so2_b[b] + 2.0 * vxi_b[b] * (1.0 - phi ** hs) + (sL_b ** 2 + lam_c_ * (s_sc[b] ** 2)) * hs
            okv = np.isfinite(D_var[b])
            wv = math.sqrt(w_oct[b] / norm_b[b])
            out.append(wv * (pred_v[okv] - D_var[b, okv]))
            # 2) Direct CRN IQR variogram residual (h=1..13)
            dX_b = base_dX[b] + sL_b * etaL_cum + j_sd * j_cum_crn
            q25, q75 = np.quantile(dX_b, [0.25, 0.75], axis=1)
            pred_r = ((q75 - q25) / cr.IQR_TO_SD) ** 2
            okr = np.isfinite(D_rob[b, :H_rob])
            wr = math.sqrt(w_oct[b] / norm_r[b])
            out.append(wr * (pred_r[okr] - D_rob[b, :H_rob][okr]))
        return np.concatenate(out)

    if free_bJ:
        th0 = np.array([sL0_tot * 0.6, beta_tot, max(0.4 * sL0_tot ** 2, 1e-5), max(b_xi, 0.05)])
        lb_j = np.array([0.0 if allow_zero_core else 1e-4, -0.25, 0.0, 0.0])
        ub_j = np.array([0.8, 0.50, 0.5, 0.6])
    else:
        th0 = np.array([sL0_tot * 0.6, beta_tot, max(0.4 * sL0_tot ** 2, 1e-5)])
        lb_j = np.array([0.0 if allow_zero_core else 1e-4, -0.25, 0.0])
        ub_j = np.array([0.8, 0.50, 0.5])

    sol_j = least_squares(joint_res, np.clip(th0, lb_j + 1e-6, ub_j - 1e-6), bounds=(lb_j, ub_j),
                          diff_step=1e-3, max_nfev=120)
    if free_bJ:
        sL0_c, beta_c, lam_c, bJ_hat = [float(v) for v in sol_j.x]
    else:
        sL0_c, beta_c, lam_c = [float(v) for v in sol_j.x]
        bJ_hat = max(b_xi, 0.0)

    return dict(
        r6_sigma_L0=float(p_r6.sigma_L0),
        r6_beta=float(p_r6.beta),
        r6_jump_var_K=float(p_r6.jump_lam * p_r6.jump_c),
        r6_gap_share=float(p_r6.jump_lam * p_r6.jump_c / max(p_r6.sigma_L0 ** 2 + p_r6.jump_lam * p_r6.jump_c, 1e-12)),
        p2_sL0_tot=sL0_tot,
        p2_beta_tot=beta_tot,
        p2_sL0_core=sL0_c,
        p2_beta_core=beta_c,
        p2_lam_c=lam_c,
        p2_bJ=bJ_hat,
        p2_gap_share=float(lam_c / max(sL0_c ** 2 + lam_c, 1e-12)),
        d_log_sL0=float(math.log(max(sL0_c, 1e-6) / max(float(p_r6.sigma_L0), 1e-6))),
        d_beta=float(beta_c - float(p_r6.beta)),
    )


def sim_synthetic_panel(T, K, sL0, beta, lam_j, jump_sd, a_e=0.0, seed=0):
    """Fast synthetic panel at realistic scale (N=4K, K=2000 for speed) matching Comments-like params."""
    rng = np.random.default_rng(seed)
    N = 4 * K
    L = np.linspace(10.0, 2.0, N)
    L_K = float(L[K - 1])
    z_K = math.log((K - 0.5) / N)
    phi = 0.90
    V_xi = 0.16
    s_obs = 0.30
    xi = math.sqrt(V_xi) * rng.standard_normal(N)
    M = np.zeros(N)
    rho_m = 2.0 ** (-1.0 / 52.0)
    c_xi = math.sqrt(1.0 - phi * phi)
    X = np.empty((T, N), dtype=np.float64)
    R = np.empty((T, N), dtype=np.float64)
    mean_abs_Z = math.sqrt(2.0 / math.pi)
    for t in range(T):
        order = np.argsort(-(L + M))
        rk = np.empty(N, dtype=np.float64)
        rk[order] = np.arange(1, N + 1)
        z = np.log(np.clip((rk - 0.5) / N, cr.Z_CLIP, 1.0))
        sL = sL0 * np.exp(-beta * np.clip(L - L_K, -6.0, 6.0))
        J = np.zeros(N)
        if lam_j > 0 and jump_sd > 0:
            hit = rng.random(N) < lam_j
            if hit.any():
                J[hit] = jump_sd * rng.standard_normal(int(hit.sum()))
        M_new = rho_m * M + a_e * (np.abs(J) - (lam_j * jump_sd * mean_abs_Z))
        L = L + sL * rng.standard_normal(N) + J + (M - M_new)
        M = M_new
        # Keep ladder centered & gently balanced
        L = L - np.mean(L) + 6.0
        xi = phi * xi + math.sqrt(V_xi) * c_xi * rng.standard_normal(N)
        Xt = L + M + xi + s_obs * rng.standard_normal(N)
        X[t] = Xt
        ordx = np.argsort(-Xt)
        rx = np.empty(N, dtype=np.float64)
        rx[ordx] = np.arange(1, N + 1)
        R[t] = rx
    return X, R


def main():
    t0 = time.time()
    print("=== SCREEN S2A: AUDIT OF LAPLACE-VS-GAUSSIAN MARK LAW IN common_rankdiff.py ===")
    print("Code inspection result:")
    print("  - In estimate_common (line 1163), scale_moment='meta' calls _robust_fit_for(0.0, 0.0, fit_var, 3).")
    print("  - Lines 1183-1198 (scale_moment='meta') NEVER call _robust_fit_for with lam_j > 0!")
    print("  - Therefore, line 868 (Laplace mark draw inside _model_increment_ratio) is NEVER EXECUTED in Round 6 meta-S2.")
    print("  - It ONLY executes in opt-in scale_moment='robust' (line 1203), where jump_dist='laplace' matches.")
    print("  - HOWEVER, if a jump-aware meta refit or P2 surface fit passes Gaussian jumps into _model_increment_ratio,")
    print("    it WOULD draw Laplace unless fixed! Testing both Gaussian & Laplace in P2 below.\n")

    results = {
        "code_audit": {
            "meta_s2_executes_laplace_line_868": False,
            "reason": "Lines 1163 & 1183-1198 call _robust_fit_for(0.0, 0.0, ...) with jump=None; line 1203 is robust-only.",
        },
        "empirical_p2": {},
        "plants": {},
    }

    print("=== SCREEN S2B: P2 JOINT SURFACE ESTIMATOR ON 4 EMPIRICAL DEVELOPMENT PANELS ===")
    print(f"{'Panel':<24} | {'R6 sL0':>7} {'P2 sL0':>7} {'dlogL':>7} | {'R6 b':>6} {'P2 b':>6} {'db':>7} | {'R6 jVar':>7} {'P2 jVar':>7} | {'P2 bJ':>6}")
    print("-" * 108)
    for pn, cfg in PANELS.items():
        data, sb = load_cached(pn)
        X, R, K = data["X"], data["R"], int(data["K"])
        res_fix = fit_p2_surface(X, R, K, spec_b=sb if cfg["spec_b"] else None, jump_dist="gaussian", free_bJ=False)
        res_free = fit_p2_surface(X, R, K, spec_b=sb if cfg["spec_b"] else None, jump_dist="gaussian", free_bJ=True)
        res_lap = fit_p2_surface(X, R, K, spec_b=sb if cfg["spec_b"] else None, jump_dist="laplace", free_bJ=False)
        results["empirical_p2"][pn] = {"fixed_bJ_gauss": res_fix, "free_bJ_gauss": res_free, "fixed_bJ_laplace": res_lap}
        print(f"{pn:<24} | {res_fix['r6_sigma_L0']:7.4f} {res_fix['p2_sL0_core']:7.4f} {res_fix['d_log_sL0']:+7.3f} | "
              f"{res_fix['r6_beta']:6.3f} {res_fix['p2_beta_core']:6.3f} {res_fix['d_beta']:+7.3f} | "
              f"{res_fix['r6_jump_var_K']:7.5f} {res_fix['p2_lam_c']:7.5f} | {res_free['p2_bJ']:6.3f}")
        print(f"   (Laplace vs Gauss check in P2: sL0_lap={res_lap['p2_sL0_core']:.4f} vs gauss={res_fix['p2_sL0_core']:.4f}, "
              f"lam_c_lap={res_lap['p2_lam_c']:.5f} vs gauss={res_fix['p2_lam_c']:.5f})")

    # Planted recovery tests (5 seeds each at K=1200, N=4800, T=213 for fast <2 min runtime)
    print("\n=== SCREEN S2C: PLANTED RECOVERY TESTS (T=213, 5 SEEDS EACH) ===")
    plant_specs = {
        "zero_core": dict(sL0=0.0, beta=0.0, lam_j=0.02, jump_sd=0.55, a_e=0.0),
        "coexistence": dict(sL0=0.075, beta=0.08, lam_j=0.02, jump_sd=0.45, a_e=0.0),
        "h1_ae_neg04": dict(sL0=0.075, beta=0.08, lam_j=0.02, jump_sd=0.45, a_e=-0.4),
    }
    for pname, sp in plant_specs.items():
        sL2_true = sp["sL0"] ** 2
        jvar_true = sp["lam_j"] * (sp["jump_sd"] ** 2)
        p2_sL2s, p2_jvars, r6_sL2s, r6_jvars = [], [], [], []
        for s in range(5):
            Xp, Rp = sim_synthetic_panel(213, 1000, sp["sL0"], sp["beta"], sp["lam_j"], sp["jump_sd"], a_e=sp["a_e"], seed=100 + s)
            r = fit_p2_surface(Xp, Rp, 1000, spec_b=None, jump_dist="gaussian", free_bJ=False)
            p2_sL2s.append(r["p2_sL0_core"] ** 2)
            p2_jvars.append(r["p2_lam_c"])
            r6_sL2s.append(r["r6_sigma_L0"] ** 2)
            r6_jvars.append(r["r6_jump_var_K"])
        p2_sL2s, p2_jvars = np.array(p2_sL2s), np.array(p2_jvars)
        r6_sL2s, r6_jvars = np.array(r6_sL2s), np.array(r6_jvars)
        results["plants"][pname] = {
            "true_sL2": sL2_true,
            "true_jvar": jvar_true,
            "p2_sL2_mean": float(p2_sL2s.mean()),
            "p2_sL2_q05_q95": [float(np.quantile(p2_sL2s, 0.05)), float(np.quantile(p2_sL2s, 0.95))],
            "p2_jvar_mean": float(p2_jvars.mean()),
            "p2_jvar_rel_bias": float((p2_jvars.mean() - jvar_true) / max(jvar_true, 1e-9)),
            "r6_sL2_mean": float(r6_sL2s.mean()),
            "r6_jvar_mean": float(r6_jvars.mean()),
            "r6_jvar_rel_bias": float((r6_jvars.mean() - jvar_true) / max(jvar_true, 1e-9)),
        }
        print(f"  Plant {pname:<12}: true (sL2={sL2_true:.5f}, jVar={jvar_true:.5f})")
        print(f"    R6 seq: sL2={r6_sL2s.mean():.5f}, jVar={r6_jvars.mean():.5f} (bias {100*(r6_jvars.mean()-jvar_true)/jvar_true:+.1f}%)")
        print(f"    P2 jnt: sL2={p2_sL2s.mean():.5f} [{np.quantile(p2_sL2s,0.05):.5f},{np.quantile(p2_sL2s,0.95):.5f}], "
              f"jVar={p2_jvars.mean():.5f} (bias {100*(p2_jvars.mean()-jvar_true)/jvar_true:+.1f}%)")

    # Evaluate Go/No-Go
    stab_ok = sum(
        (abs(results["empirical_p2"][pn]["fixed_bJ_gauss"]["d_log_sL0"]) < 0.1 and
         abs(results["empirical_p2"][pn]["fixed_bJ_gauss"]["d_beta"]) < 0.05)
        for pn in ["facebook_a", "reddit_comments_ext", "reddit_submissions_long"]
    )
    zc_ok = results["plants"]["zero_core"]["p2_sL2_q05_q95"][0] < 1e-4
    coex_ok = (abs(results["plants"]["coexistence"]["p2_sL2_mean"] - 0.075**2) / (0.075**2) <= 0.25 and
               abs(results["plants"]["coexistence"]["p2_jvar_rel_bias"]) <= 0.25)
    h1_ok = abs(results["plants"]["h1_ae_neg04"]["p2_jvar_rel_bias"]) <= 0.20
    results["summary"] = {
        "r6_bug_immaterial": True,
        "p2_emp_stability_count_of_3": int(stab_ok),
        "p2_zero_core_pass": bool(zc_ok),
        "p2_coexistence_pass": bool(coex_ok),
        "p2_h1_bias_pass": bool(h1_ok),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    print(f"\n>>> SCREEN S2 SUMMARY: R6 bug immaterial=True | P2 stab={stab_ok}/3, zero_core={zc_ok}, coex={coex_ok}, h1_bias={h1_ok} ({time.time()-t0:.1f}s) <<<")
    OUT.write_text(json.dumps(results, indent=2))
    print(f"Saved {OUT}")


if __name__ == "__main__":
    main()
