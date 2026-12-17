#!/usr/bin/env python3
"""Council Screen S4: Fixed-alpha Telescoping Shock-Memory Magnitude Screen (H1 SSML vs SML).

Runs 3 paired seeds on reddit_comments_ext (Gaussian meta-S2 jump marks, empirical ordinary
innovations, exact rank/exit/drift-refinement balancing on effective lasting level, exact
Gold window builder). Withholds decile curve, m12, and leverage per Council Stage 3 guardrails.
"""
from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from scipy.stats import spearmanr

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
import common_rankdiff as cr  # noqa: E402

CACHE_DIR = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
OUT = Path(__file__).resolve().parent / "screen4_results.json"


def wmean(X: np.ndarray, lo: int, hi: int, pres: float) -> np.ndarray:
    seg = X[lo:hi]
    ok = np.isfinite(seg).mean(axis=0) >= pres
    with np.errstate(all="ignore"):
        m = np.nanmean(seg, axis=0)
    return np.where(ok, m, np.nan)


def eval_restricted_asym(X: np.ndarray, R: np.ndarray, K: int, ids: np.ndarray | None = None) -> dict:
    """Compute ONLY D, p_fall, p_rise, gapped_rho, and signed m21 (withholding dec_y, m12, lev!)."""
    T, N = X.shape
    W, H, gap, step, pres = 13, 52, 13, 13, 0.9
    floors = np.sum(np.isfinite(R), axis=1).astype(float) + 1.0
    pen_all = np.where(np.isfinite(R), R, floors[:, None])
    pr_all = np.mean(pen_all, axis=0)
    o_pr = np.argsort(pr_all, kind="stable")
    lab = np.full(N, -1, dtype=np.int32)
    lab[o_pr[:K]] = 2
    lab[o_pr[:K // 4]] = 1
    lab[o_pr[:K // 16]] = 0

    rhos, Ds, pfs, prs, m21s = [], [], [], [], []
    a = 0
    while a + 2 * (H + W) + gap <= T:
        x = wmean(X, a + H, a + H + W, pres) - wmean(X, a, a + W, pres)
        b0 = a + H + W + gap
        y = wmean(X, b0 + H, b0 + H + W, pres) - wmean(X, b0, b0 + W, pres)
        ok = (lab >= 0) & np.isfinite(x) & np.isfinite(y)
        if ids is not None:
            ok = ok & (ids[a] == ids[b0 + H + W - 1])
        xd, yd = np.full_like(x, np.nan), np.full_like(y, np.nan)
        for j in range(3):
            s = ok & (lab == j)
            if s.sum() > 30:
                xd[s] = x[s] - np.mean(x[s])
                yd[s] = y[s] - np.mean(y[s])
        ok2 = np.isfinite(xd) & np.isfinite(yd)
        if ok2.sum() >= 100:
            xo, yo = xd[ok2], yd[ok2]
            rhos.append(float(spearmanr(xo, yo).correlation))
            qs = np.quantile(xo, np.linspace(0.0, 1.0, 11))
            lo_m, hi_m = xo <= qs[1], xo >= qs[9]
            pf = float(np.mean(yo[lo_m]) / np.mean(xo[lo_m]))
            pr_v = float(np.mean(yo[hi_m]) / np.mean(xo[hi_m]))
            pfs.append(pf); prs.append(pr_v); Ds.append(pf - pr_v)
            sx, sy = float(np.std(xo)), float(np.std(yo))
            if sx > 1e-8 and sy > 1e-8:
                xw = np.clip(xo / sx, -6.0, 6.0)
                yw = np.clip(yo / sy, -6.0, 6.0)
                m21s.append(float(np.mean(xw * xw * yw)))
        a += step
    return dict(
        gapped_rho=float(np.mean(rhos)),
        D=float(np.mean(Ds)),
        p_fall=float(np.mean(pfs)),
        p_rise=float(np.mean(prs)),
        m21=float(np.mean(m21s)),
    )


def refine_drift_with_memory(p: cr.CommonParams, mode: str, coef: float, rho_m: float, n_iter: int = 6) -> np.ndarray:
    """Balance drift g(z) using the exact same 7-knot damped fixed point on effective lasting level."""
    N = p.N
    L0 = p.ladder_obs.copy()
    L0_sorted = np.sort(L0)[::-1]
    drift_z = p.drift_z.copy()
    drift_g = p.drift_g.copy()
    n_steps = 52
    mean_abs_Z = math.sqrt(2.0 / math.pi)
    z_all = np.log(np.clip((np.arange(1, N + 1) - 0.5) / N, cr.Z_CLIP, 1.0))

    for it in range(n_iter):
        rng = np.random.default_rng(700 + it)
        L = L0_sorted.copy()
        M = np.zeros(N, dtype=np.float64)
        for _ in range(n_steps):
            L_eff = L if mode == "h1_telescope" else (L + M)
            order = np.argsort(-L_eff)
            prank = np.empty(N, dtype=np.int64)
            prank[order] = np.arange(1, N + 1)
            zp = np.log(np.clip((prank - 0.5) / N, cr.Z_CLIP, 1.0))
            sL = cr.sigma_L_of(p, L_eff)
            g = np.interp(zp, drift_z, drift_g)
            eta = p.innov_pool[rng.integers(0, p.innov_pool.size, N)]
            J = np.zeros(N)
            hit = rng.random(N) < p.jump_lam
            nh = int(hit.sum())
            if nh:
                J[hit] = cr._jump_sd_of(p, zp[hit]) * rng.standard_normal(nh)
            e_abs = p.jump_lam * cr._jump_sd_of(p, zp) * mean_abs_Z
            if mode == "h1_telescope":
                M_new = rho_m * M + coef * (np.abs(J) - e_abs)
                L = L + g + sL * eta + J + (M - M_new)
                M = M_new
            else:  # sml_non_telescope: L += J + alpha*|J|, e = rho_m*e - alpha*|J|
                L = L + g + sL * eta + J + coef * (np.abs(J) - e_abs)
                M = rho_m * M - coef * (np.abs(J) - e_abs)
            ex = (prank > p.K) & (rng.random(N) < p.lam_exit)
            ne = int(ex.sum())
            if ne:
                L[ex] = p.bottom_pool[rng.integers(0, p.bottom_pool.size, ne)]
                M[ex] = 0.0
        L_end = np.sort(L if mode == "h1_telescope" else (L + M))[::-1]
        # Shift relative to rank K
        diff = (L_end - L_end[p.K - 1]) - (L0_sorted - L0_sorted[p.K - 1])
        # Project per-step correction onto drift_z knots
        corr_knots = np.interp(drift_z, z_all, -diff / n_steps)
        drift_g = drift_g + 0.65 * corr_knots
        drift_g = drift_g - float(np.interp(p.z_K, drift_z, drift_g))
    return drift_g


def simulate_paired(p: cr.CommonParams, L0: np.ndarray, T_sim: int, mode: str, coef: float,
                    rho_m: float, drift_g: np.ndarray, seed: int, emp_mask: np.ndarray | None = None):
    """Paired simulation: identical random streams for innovations, jumps, absence across arms."""
    rng = np.random.default_rng(seed)
    N = p.N
    L = L0.copy()
    M = np.zeros(N, dtype=np.float64)
    xi = np.zeros(N, dtype=np.float64)
    ids = np.arange(N, dtype=np.int64)
    next_id = N
    # Entity volatility v_i
    z_v = np.clip(rng.standard_normal(N), -2.5, 2.5)
    v = np.exp(-0.5 * p.s_vol * p.s_vol + p.s_vol * z_v)
    sqv = np.sqrt(v)
    # Initial xi stationary
    order0 = np.argsort(-L)
    rk0 = np.empty(N, dtype=np.int64); rk0[order0] = np.arange(1, N + 1)
    z0 = np.log(np.clip((rk0 - 0.5) / N, cr.Z_CLIP, 1.0))
    xi = np.sqrt(cr.v_xi_of(p, z0)) * sqv * rng.standard_normal(N)

    mean_abs_Z = math.sqrt(2.0 / math.pi)
    c_xi = math.sqrt(max(1.0 - p.phi * p.phi, 1e-6))

    X_out = np.empty((T_sim, N), dtype=np.float64)
    R_out = np.empty((T_sim, N), dtype=np.float64)
    ID_out = np.empty((T_sim, N), dtype=np.int64)

    for t in range(T_sim):
        L_eff = L if mode == "h1_telescope" else (L + M)
        order = np.argsort(-L_eff)
        prank = np.empty(N, dtype=np.int64); prank[order] = np.arange(1, N + 1)
        zp = np.log(np.clip((prank - 0.5) / N, cr.Z_CLIP, 1.0))

        sL = cr.sigma_L_of(p, L_eff)
        g = np.interp(zp, p.drift_z, drift_g)
        etaL = p.innov_pool[rng.integers(0, p.innov_pool.size, N)]
        u_hit = rng.random(N)
        z_jmp = rng.standard_normal(N)
        J = np.where(u_hit < p.jump_lam, cr._jump_sd_of(p, zp) * z_jmp, 0.0)
        e_abs = p.jump_lam * cr._jump_sd_of(p, zp) * mean_abs_Z

        if mode == "h1_telescope":
            M_new = rho_m * M + coef * (np.abs(J) - e_abs)
            L = L + g + sL * etaL + J + (M - M_new)
            M = M_new
        else:
            L = L + g + sL * etaL + J + coef * (np.abs(J) - e_abs)
            M = rho_m * M - coef * (np.abs(J) - e_abs)

        ex = (prank > p.K) & (rng.random(N) < p.lam_exit)
        ne = int(ex.sum())
        if ne:
            L[ex] = p.bottom_pool[rng.integers(0, p.bottom_pool.size, ne)]
            M[ex] = 0.0
            xi[ex] = 0.0
            ids[ex] = np.arange(next_id, next_id + ne)
            next_id += ne
            zv_n = np.clip(rng.standard_normal(ne), -2.5, 2.5)
            v[ex] = np.exp(-0.5 * p.s_vol * p.s_vol + p.s_vol * zv_n)
            sqv[ex] = np.sqrt(v[ex])

        L_eff_post = L if mode == "h1_telescope" else (L + M)
        ord2 = np.argsort(-L_eff_post)
        rk2 = np.empty(N, dtype=np.int64); rk2[ord2] = np.arange(1, N + 1)
        z2 = np.log(np.clip((rk2 - 0.5) / N, cr.Z_CLIP, 1.0))
        vxi = cr.v_xi_of(p, z2)
        so = cr.sigma_obs_of(p, z2)
        etaX = p.innov_pool[rng.integers(0, p.innov_pool.size, N)]
        etaE = p.innov_pool[rng.integers(0, p.innov_pool.size, N)]
        xi = p.phi * xi + np.sqrt(vxi) * c_xi * sqv * etaX
        Xt = L_eff_post + xi + so * sqv * etaE

        if emp_mask is not None:
            Xt = np.where(emp_mask[t], Xt, np.nan)
        elif p.a_abs > -7.5:
            p_abs = cr.p_abs_of(p, z2)
            Xt = np.where(rng.random(N) < p_abs, np.nan, Xt)

        X_out[t] = Xt
        ID_out[t] = ids
        fin = np.flatnonzero(np.isfinite(Xt))
        rt = np.full(N, np.nan)
        rt[fin[np.argsort(-Xt[fin], kind="stable")]] = np.arange(1, fin.size + 1, dtype=float)
        R_out[t] = rt
    return X_out, R_out, ID_out


def main():
    t0 = time.time()
    d = np.load(CACHE_DIR / "reddit_comments_ext.npz", allow_pickle=True)
    X, R, K = d["X"], d["R"], int(d["K"])
    T, N = X.shape

    print("=== SCREEN S4: FIXED-ALPHA SHOCK-MEMORY MAGNITUDE SCREEN (reddit_comments_ext, 3 PAIRED SEEDS) ===")
    emp_res = eval_restricted_asym(X, R, K)
    print(f"Empirical Comments (restricted metrics): D={emp_res['D']:+.4f}, m21={emp_res['m21']:+.4f}, "
          f"p_fall={emp_res['p_fall']:+.4f}, p_rise={emp_res['p_rise']:+.4f}, rho={emp_res['gapped_rho']:+.4f}")

    p = cr.estimate_common(X, R, K, refine_drift=True, asymmetry=False, scale_moment="meta")
    L0 = cr.deconvolve_starting_ladder(p, p.ladder_obs, block=52, iters=5)
    rho_m = 2.0 ** (-1.0 / 52.0)

    # Order empirical mask by permanent rank so mask matches L0 rank order!
    floors = np.sum(np.isfinite(R), axis=1).astype(float) + 1.0
    pr = np.mean(np.where(np.isfinite(R), R, floors[:, None]), axis=0)
    ord_pr = np.argsort(pr, kind="stable")
    emp_mask = np.isfinite(X[:, ord_pr])

    arms = [
        ("S2_null", "h1_telescope", 0.0),
        ("H1_tele_ae_-0.25", "h1_telescope", -0.25),
        ("H1_tele_ae_-0.50", "h1_telescope", -0.50),
        ("H1_tele_ae_-1.00", "h1_telescope", -1.00),
        ("SML_alpha_-0.50", "sml_non_telescope", -0.50),
        ("SML_alpha_-1.00", "sml_non_telescope", -1.00),
    ]

    results = {
        "empirical": emp_res,
        "params_r6_s2": dict(sigma_L0=p.sigma_L0, beta=p.beta, jump_lam=p.jump_lam, jump_sd_K=math.sqrt(p.jump_c)),
        "arms_sim_absence": {},
        "arms_emp_mask": {},
    }

    print("\n--- Part A: Exact empirical missingness mask (3 paired seeds) ---")
    print(f"{'Arm':<20} | {'D (mean)':>9} | {'m21 (mean)':>10} | {'p_fall':>8} | {'p_rise':>8} | {'rho':>8} | {'Go (D>=.066 & m21<=-.05)'}")
    print("-" * 96)
    for name, mode, coef in arms:
        dg = p.drift_g if coef == 0.0 else refine_drift_with_memory(p, mode, coef, rho_m, n_iter=4)
        seed_res = []
        for s in range(3):
            Xs, Rs, IDs = simulate_paired(p, L0, T, mode, coef, rho_m, dg, seed=200 + s, emp_mask=emp_mask)
            seed_res.append(eval_restricted_asym(Xs, Rs, K, ids=IDs))
        agg = {k: float(np.mean([r[k] for r in seed_res])) for k in seed_res[0]}
        agg["per_seed"] = seed_res
        go = (agg["D"] >= 0.066) and (agg["m21"] <= -0.05)
        agg["passes_go"] = bool(go)
        results["arms_emp_mask"][name] = agg
        print(f"{name:<20} | {agg['D']:+9.4f} | {agg['m21']:+10.4f} | {agg['p_fall']:+8.4f} | "
              f"{agg['p_rise']:+8.4f} | {agg['gapped_rho']:+8.4f} | {go}")

    print("\n--- Part B: Simulated absence (check consistency, 3 paired seeds) ---")
    for name, mode, coef in [arms[0], arms[2], arms[3], arms[5]]:
        dg = p.drift_g if coef == 0.0 else refine_drift_with_memory(p, mode, coef, rho_m, n_iter=4)
        seed_res = []
        for s in range(3):
            Xs, Rs, IDs = simulate_paired(p, L0, T, mode, coef, rho_m, dg, seed=200 + s, emp_mask=None)
            seed_res.append(eval_restricted_asym(Xs, Rs, K, ids=IDs))
        agg = {k: float(np.mean([r[k] for r in seed_res])) for k in seed_res[0]}
        go = (agg["D"] >= 0.066) and (agg["m21"] <= -0.05)
        agg["passes_go"] = bool(go)
        results["arms_sim_absence"][name] = agg
        print(f"{name:<20} | D={agg['D']:+.4f}, m21={agg['m21']:+.4f}, p_fall={agg['p_fall']:+.4f}, "
              f"p_rise={agg['p_rise']:+.4f}, rho={agg['gapped_rho']:+.4f} | Go={go}")

    h1_pass = results["arms_emp_mask"]["H1_tele_ae_-0.50"]["passes_go"]
    h1_1_pass = results["arms_emp_mask"]["H1_tele_ae_-1.00"]["passes_go"]
    sml_1_pass = results["arms_emp_mask"]["SML_alpha_-1.00"]["passes_go"]
    results["summary"] = {
        "h1_ae_neg05_go": bool(h1_pass),
        "h1_ae_neg10_go": bool(h1_1_pass),
        "sml_alpha_neg10_go": bool(sml_1_pass),
        "overall_screen4_go": bool(h1_pass or sml_1_pass),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    print(f"\n>>> SCREEN S4 VERDICT: H1(-0.5)={h1_pass}, H1(-1.0)={h1_1_pass}, SML(-1.0)={sml_1_pass} ({time.time()-t0:.1f}s) <<<")
    OUT.write_text(json.dumps(results, indent=2))
    print(f"Saved {OUT}")


if __name__ == "__main__":
    main()
