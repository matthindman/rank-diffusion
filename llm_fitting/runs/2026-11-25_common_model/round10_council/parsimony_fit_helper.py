#!/usr/bin/env python3
"""Exact constrained-refit helper for the Research Council Parsimony & Mechanism Ablation Suite.

Leaves llm_fitting/common_rankdiff.py 100% untouched. Every restricted arm performs an exact
constrained WLS refit of intercepts/shared slopes, propagates restricted b_xi into the jump-gap
denominator (jump_c), recomputes closed-form Atlas drift, and runs 6-step drift refinement
(except A6_analytic_drift which intentionally omits refinement).
"""
from __future__ import annotations

import math
import sys
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
import common_rankdiff as cr  # noqa: E402

ARMS = [
    # Baseline
    ("M0_R6",             dict(sc=12, label="Round 6 Champion (full 12 sc)")),
    # Nested parsimony path (incorporating both Astra & Opus recommendations)
    ("P1_no_exit",        dict(sc=11, no_exit=True, label="Drop buffer exit (lam_exit=0)")),
    ("P2_shared_slope",   dict(sc=11, shared_slope=True, label="Shared short-run slope (b_xi=b_obs, beta free)")),
    ("P3_shared_no_exit", dict(sc=10, no_exit=True, shared_slope=True, label="lam_exit=0 + shared short-run slope (beta free)")),
    ("P4_m3_9sc",         dict(sc=9,  no_exit=True, beta_zero=True, shared_slope=True, label="Opus M3: lam_exit=0, beta=0, shared b_T")),
    ("P5_homog_8sc",      dict(sc=8,  no_exit=True, beta_zero=True, flat_noise=True, label="Rank-homog dynamics: 6 dyn + 2 absence")),
    ("P6_minimal_6sc",    dict(sc=6,  no_exit=True, beta_zero=True, flat_noise=True, no_absence=True, label="Fully observed core: 6 dyn, no absence")),
    # One-at-a-time mechanism & non-parametric ablations from M0_R6
    ("A1_beta0",          dict(sc=11, beta_zero=True, label="Single ablation: beta=0 alone")),
    ("A2_svol0",          dict(sc=11, no_svol=True, label="Single ablation: s_vol=0 alone")),
    ("A3_s2var",          dict(sc=11, s2_var=True, label="Single ablation: c_J=0 (smooth S2-var)")),
    ("A5_gauss_innov",    dict(sc=12, gauss_innov=True, label="Non-param ablation: Gaussian innovations")),
    ("A6_analytic_drift", dict(sc=12, analytic_drift=True, label="Non-param ablation: closed-form Atlas drift only")),
]


def _band_weights(X: np.ndarray, R: np.ndarray, K: int, floors: np.ndarray | None) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    T, N = X.shape
    if floors is None:
        floors = np.sum(np.isfinite(R), axis=1).astype(float) + 1.0
    pen = np.where(np.isfinite(R), R, floors[:, None])
    rperm = np.mean(pen, axis=0)
    pres = np.isfinite(R).mean(axis=0)
    pr_ord = np.empty(N, dtype=float)
    pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, N + 1)
    edges = cr._band_edges(K, N)
    nb = len(edges) - 1
    band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
    band_of = np.where(pres >= 0.5, band_all, -1)
    band_n = np.array([float(np.sum(band_of == b)) for b in range(nb)])
    w_oct = np.minimum(band_n, 100.0)
    in_k = np.arange(nb) < nb - 1
    return w_oct, in_k, band_n


def fit_all_arms(
    X: np.ndarray,
    R: np.ndarray,
    K: int,
    floors: np.ndarray | None = None,
    spec_b: tuple[np.ndarray, np.ndarray] | None = None,
) -> dict[str, cr.CommonParams]:
    """Fit M0_R6 and all 11 restricted/ablation arms with exact constrained WLS refitting."""
    # Base runs (only 3 calls to estimate_common instead of 12!)
    p_meta_unr = cr.estimate_common(X, R, K=K, floors=floors, spec_b=spec_b,
                                    refine_drift=False, innov_mode="empirical", asymmetry=False, scale_moment="meta")
    p_var_ref = cr.estimate_common(X, R, K=K, floors=floors, spec_b=spec_b,
                                   refine_drift=True, innov_mode="empirical", asymmetry=False, scale_moment="variance")
    p_gauss_ref = cr.estimate_common(X, R, K=K, floors=floors, spec_b=spec_b,
                                     refine_drift=True, innov_mode="gaussian", asymmetry=False, scale_moment="meta")

    w_oct, in_k, _ = _band_weights(X, R, K, floors)
    diag = p_meta_unr.diag
    band_z = np.asarray(diag["band_z"], float)
    band_level = np.asarray(diag["band_level"], float)
    sL2_b = np.asarray(diag["sL2_band"], float)
    vxi_b = np.asarray(diag["vxi_band"], float)
    so2_b = np.asarray(diag["so2_band"], float)
    z_K = float(p_meta_unr.z_K)
    L_K = float(p_meta_unr.L_K)
    dz_b = band_z - z_K

    spec_b_pinned = p_meta_unr.spec_b_pinned
    if spec_b_pinned:
        so_floor_b = np.exp(np.clip(p_meta_unr.a_obs_floor + p_meta_unr.b_obs_floor * dz_b, -6.0, 3.0))
        obs_src = np.maximum(so2_b - so_floor_b ** 2, 0.0)
    else:
        obs_src = so2_b

    jump_d = diag.get("jumps", {})
    gap_band = np.asarray(jump_d.get("gap_band", np.zeros_like(band_z)), float) if "gap_band" in jump_d else np.zeros_like(band_z)
    jump_active = bool(p_meta_unr.jump_lam > 0.0 and p_meta_unr.jump_c > 0.0)
    if jump_active:
        assert np.any(np.nan_to_num(gap_band) > 0.0), f"Missing gap_band in diag['jumps']: keys={list(diag.keys())}"

    def _refine_arm(p_base: cr.CommonParams, cfg: dict) -> cr.CommonParams:
        sigma_L0 = float(p_base.sigma_L0)
        beta = float(p_base.beta)
        a_xi = float(p_base.a_xi)
        b_xi = float(p_base.b_xi)
        a_obs = float(p_base.a_obs)
        b_obs = float(p_base.b_obs)
        jump_lam = float(p_base.jump_lam)
        jump_c = float(p_base.jump_c)
        s_vol = float(p_base.s_vol)
        a_abs = float(p_base.a_abs)
        b_abs = float(p_base.b_abs)
        lam_exit = float(p_base.lam_exit)

        # 1. Constrained lasting intercept when beta = 0
        if cfg.get("beta_zero"):
            ok_L = in_k & np.isfinite(sL2_b) & (sL2_b > 1e-7) & np.isfinite(band_level)
            if ok_L.any():
                c0 = float(np.sum(w_oct[ok_L] * np.log(sL2_b[ok_L])) / max(float(np.sum(w_oct[ok_L])), 1e-12))
                sigma_L0 = float(math.exp(0.5 * c0))
            beta = 0.0

        # 2. Constrained short-run noise slopes (shared_slope or flat_noise)
        ok_xi = in_k & np.isfinite(vxi_b) & (vxi_b > 1e-7)
        ok_ob = in_k & np.isfinite(obs_src) & (obs_src > 1e-7)
        if cfg.get("shared_slope"):
            # Joint octave-weighted regression with separate intercepts (a_xi, a_obs) and one shared slope b_T
            rows_X, rows_y, rows_w = [], [], []
            if ok_xi.any():
                idx = np.flatnonzero(ok_xi)
                X1 = np.column_stack([np.ones(idx.size), np.zeros(idx.size), dz_b[idx]])
                rows_X.append(X1); rows_y.append(0.5 * np.log(vxi_b[idx])); rows_w.append(w_oct[idx])
            if ok_ob.any():
                idx = np.flatnonzero(ok_ob)
                X2 = np.column_stack([np.zeros(idx.size), np.ones(idx.size), dz_b[idx]])
                rows_X.append(X2); rows_y.append(0.5 * np.log(obs_src[idx])); rows_w.append(w_oct[idx])
            if ok_xi.any() and ok_ob.any():
                Xm = np.vstack(rows_X)
                ym = np.concatenate(rows_y)
                wm = np.concatenate(rows_w)
                sw = np.sqrt(wm)
                coef, _, _, _ = np.linalg.lstsq(Xm * sw[:, None], ym * sw, rcond=None)
                a_xi, a_obs, b_T = float(coef[0]), float(coef[1]), float(coef[2])
                b_xi, b_obs = b_T, b_T
            elif ok_xi.any():
                b_obs = b_xi
        elif cfg.get("flat_noise"):
            if ok_xi.any():
                a_xi = float(np.sum(w_oct[ok_xi] * (0.5 * np.log(vxi_b[ok_xi]))) / max(float(np.sum(w_oct[ok_xi])), 1e-12))
            b_xi = 0.0
            if ok_ob.any():
                a_obs = float(np.sum(w_oct[ok_ob] * (0.5 * np.log(obs_src[ok_ob]))) / max(float(np.sum(w_oct[ok_ob])), 1e-12))
            else:
                a_obs = -8.0 if spec_b_pinned else a_obs
            b_obs = 0.0

        # 3. Propagate restricted b_xi into jump-gap denominator jump_c!
        if jump_active and (cfg.get("shared_slope") or cfg.get("flat_noise")):
            s_sc_new = cr._jump_scale_of(b_xi, band_z, z_K)
            ok0 = in_k & np.isfinite(gap_band) & np.isfinite(s_sc_new)
            if ok0.any():
                lam_c_new = float(np.sum(w_oct[ok0] * gap_band[ok0]) / max(float(np.sum(w_oct[ok0] * (s_sc_new[ok0] ** 2))), 1e-12))
                jump_c = max(lam_c_new / jump_lam, 0.0)

        # 4. Hygiene & volatility switches
        if cfg.get("no_exit"):
            lam_exit = 0.0
        if cfg.get("no_absence"):
            a_abs, b_abs = -20.0, 0.0
        if cfg.get("no_svol"):
            s_vol = 0.0

        # 5. Recompute closed-form Atlas drift + 6-step refinement (unless analytic_drift)
        jump_var_fn = None
        if jump_lam > 0.0 and jump_c > 0.0:
            def jump_var_fn(z_arr, _lam=jump_lam, _c=jump_c, _b=b_xi, _zk=z_K):
                return _lam * _c * cr._jump_scale_of(_b, z_arr, _zk) ** 2
        dz, dg = cr._closed_form_atlas_drift(
            sigma_L0, beta, L_K, float(p_base.u_lo), float(p_base.u_hi),
            p_base.ladder_obs, p_base.N, jump_var_fn=jump_var_fn,
        )
        p_new = cr.replace(
            p_base,
            sigma_L0=sigma_L0, beta=beta,
            a_xi=a_xi, b_xi=b_xi, a_obs=a_obs, b_obs=b_obs,
            jump_lam=jump_lam, jump_c=jump_c,
            s_vol=s_vol, a_abs=a_abs, b_abs=b_abs, lam_exit=lam_exit,
            drift_z=dz, drift_g=dg,
        )
        if not cfg.get("analytic_drift"):
            dz_r, dg_r, _ = cr._refine_drift_smooth(p_new, p_new.ladder_obs)
            p_new = cr.replace(p_new, drift_z=dz_r, drift_g=dg_r)
        return p_new

    out = {}
    for name, cfg in ARMS:
        if cfg.get("s2_var"):
            out[name] = p_var_ref
        elif cfg.get("gauss_innov"):
            out[name] = p_gauss_ref
        elif name == "M0_R6":
            dz_r, dg_r, _ = cr._refine_drift_smooth(p_meta_unr, p_meta_unr.ladder_obs)
            out[name] = cr.replace(p_meta_unr, drift_z=dz_r, drift_g=dg_r)
        else:
            out[name] = _refine_arm(p_meta_unr, cfg)
    return out
