#!/usr/bin/env python3
"""Council Screen S3: Exact N/E Mechanism Attribution (B-P3) + Incremental Volume Retention (A-A).

Strictly DEVELOPMENT lean caches. Zero sealed data contact.
"""
from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
import common_rankdiff as cr  # noqa: E402

CACHE_DIR = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
OUT = Path(__file__).resolve().parent / "screen3_results.json"

PANELS = {
    "facebook_a": dict(W=4, H=26, gap=4, step=4, pres=0.9, spec_b=True),
    "instagram_hm": dict(W=4, H=16, gap=4, step=4, pres=0.75, spec_b=False),
    "reddit_comments_ext": dict(W=13, H=52, gap=13, step=13, pres=0.9, spec_b=False),
    "reddit_submissions_long": dict(W=13, H=52, gap=13, step=13, pres=0.9, spec_b=False),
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


def wmean(M: np.ndarray, lo: int, hi: int, pres: float) -> np.ndarray:
    seg = M[lo:hi]
    ok = np.isfinite(seg).mean(axis=0) >= pres
    with np.errstate(all="ignore"):
        m = np.nanmean(seg, axis=0)
    return np.where(ok, m, np.nan)


def compute_exact_ne_attribution(X, R, C, K, cfg, n_boot=200, seed=77):
    """Exact additive split of D, Cov(x,y), m21, m12 on identical observations and total-X denominators."""
    T, N_ent = X.shape
    # N = log1p(C) masked identically to X; E = X - N so X = N + E exactly!
    obs = np.isfinite(X) & np.isfinite(C) & (C >= 0)
    Xm = np.where(obs, X, np.nan)
    Nm = np.where(obs, np.log1p(np.maximum(C, 0.0)), np.nan)
    Em = Xm - Nm

    W, H, gap, step, pres = cfg["W"], cfg["H"], cfg["gap"], cfg["step"], cfg["pres"]
    floors = np.sum(np.isfinite(R), axis=1).astype(float) + 1.0
    pen_all = np.where(np.isfinite(R), R, floors[:, None])
    pr_all = np.mean(pen_all, axis=0)
    o_pr = np.argsort(pr_all, kind="stable")
    lab = np.full(N_ent, -1, dtype=np.int32)
    lab[o_pr[:K]] = 2
    lab[o_pr[:K // 4]] = 1
    lab[o_pr[:K // 16]] = 0

    wins = []
    a = 0
    while a + 2 * (H + W) + gap <= T:
        xX = wmean(Xm, a + H, a + H + W, pres) - wmean(Xm, a, a + W, pres)
        xN = wmean(Nm, a + H, a + H + W, pres) - wmean(Nm, a, a + W, pres)
        xE = xX - xN
        b0 = a + H + W + gap
        yX = wmean(Xm, b0 + H, b0 + H + W, pres) - wmean(Xm, b0, b0 + W, pres)
        yN = wmean(Nm, b0 + H, b0 + H + W, pres) - wmean(Nm, b0, b0 + W, pres)
        yE = yX - yN
        ok = (lab >= 0) & np.isfinite(xX) & np.isfinite(yX) & np.isfinite(xN) & np.isfinite(yN)
        xdX, ydX = np.full(N_ent, np.nan), np.full(N_ent, np.nan)
        xdN, ydN = np.full(N_ent, np.nan), np.full(N_ent, np.nan)
        xdE, ydE = np.full(N_ent, np.nan), np.full(N_ent, np.nan)
        for j in range(3):
            s = ok & (lab == j)
            if s.sum() > 30:
                xdX[s] = xX[s] - np.mean(xX[s])
                ydX[s] = yX[s] - np.mean(yX[s])
                xdN[s] = xN[s] - np.mean(xN[s])
                ydN[s] = yN[s] - np.mean(yN[s])
                xdE[s] = xdX[s] - xdN[s]
                ydE[s] = ydX[s] - ydN[s]
        ok2 = np.isfinite(xdX) & np.isfinite(ydX)
        if ok2.sum() >= 100:
            idx = np.flatnonzero(ok2)
            wins.append((idx, xdX[idx], ydX[idx], xdN[idx], ydN[idx], xdE[idx], ydE[idx]))
        a += step

    def eval_wins(w_ent=None):
        Ds, DNs, DEs = [], [], []
        covs, covNs, covEs = [], [], []
        m21s, m21Ns, m21Es = [], [], []
        m12s, m12Ns, m12Es = [], [], []
        for idx, xX, yX, xN, yN, xE, yE in wins:
            if w_ent is not None:
                w = w_ent[idx]
                keep = w > 0
                if np.sum(w[keep]) < 100:
                    continue
                xX = np.repeat(xX[keep], w[keep]); yX = np.repeat(yX[keep], w[keep])
                xN = np.repeat(xN[keep], w[keep]); yN = np.repeat(yN[keep], w[keep])
                xE = np.repeat(xE[keep], w[keep]); yE = np.repeat(yE[keep], w[keep])
            qs = np.quantile(xX, np.linspace(0.0, 1.0, 11))
            lo_m, hi_m = xX <= qs[1], xX >= qs[9]
            m1 = float(np.mean(xX[lo_m]))
            m10 = float(np.mean(xX[hi_m]))
            D = float(np.mean(yX[lo_m]) / m1 - np.mean(yX[hi_m]) / m10)
            DN = float(np.mean(yN[lo_m]) / m1 - np.mean(yN[hi_m]) / m10)
            DE = float(np.mean(yE[lo_m]) / m1 - np.mean(yE[hi_m]) / m10)
            Ds.append(D); DNs.append(DN); DEs.append(DE)
            covs.append(float(np.mean(xX * yX)))
            covNs.append(float(np.mean(xX * yN)))
            covEs.append(float(np.mean(xX * yE)))
            sx, sy = float(np.std(xX)), float(np.std(yX))
            if sx > 1e-8 and sy > 1e-8:
                # Unclipped exact additive standardized third moments (same total-X denominators!)
                xx = xX / sx; yy = yX / sy
                yNs = yN / sy; yEs = yE / sy
                xNs = xN / sx; xEs = xE / sx
                m21s.append(float(np.mean(xx * xx * yy)))
                m21Ns.append(float(np.mean(xx * xx * yNs)))
                m21Es.append(float(np.mean(xx * xx * yEs)))
                m12s.append(float(np.mean(xx * yy * yy)))
                m12Ns.append(float(np.mean(xNs * yy * yy)))
                m12Es.append(float(np.mean(xEs * yy * yy)))
        return dict(
            D=float(np.mean(Ds)), D_N=float(np.mean(DNs)), D_E=float(np.mean(DEs)),
            D_N_minus_06D=float(np.mean(DNs) - 0.6 * np.mean(Ds)),
            cov_xy=float(np.mean(covs)), cov_x_yN=float(np.mean(covNs)), cov_x_yE=float(np.mean(covEs)),
            m21=float(np.mean(m21s)), m21_N=float(np.mean(m21Ns)), m21_E=float(np.mean(m21Es)),
            m12=float(np.mean(m12s)), m12_N=float(np.mean(m12Ns)), m12_E=float(np.mean(m12Es)),
        )

    pt = eval_wins(None)
    add_err = abs(pt["D_N"] + pt["D_E"] - pt["D"])
    assert add_err < 1e-10, f"Additivity broken: {add_err}"

    # Entity-cluster bootstrap 90% CIs
    rng = np.random.default_rng(seed)
    active = np.unique(np.concatenate([w[0] for w in wins]))
    n_act = active.size
    keys = ["D", "D_N", "D_E", "D_N_minus_06D", "cov_xy", "cov_x_yN", "cov_x_yE", "m21", "m21_N", "m21_E", "m12", "m12_N", "m12_E"]
    boots = {k: [] for k in keys}
    for _ in range(n_boot):
        w_ent = np.zeros(N_ent, dtype=np.int32)
        draw = active[rng.integers(0, n_act, size=n_act)]
        np.add.at(w_ent, draw, 1)
        b = eval_wins(w_ent)
        for k in keys:
            boots[k].append(b[k])
    ci = {k: [float(np.quantile(boots[k], 0.05)), float(np.quantile(boots[k], 0.95))] for k in keys}
    return dict(n_windows=len(wins), additivity_err=add_err, point=pt, ci90=ci)


def compute_incremental_volume_screen(X, R, C, K, spec_b=None, seed=42):
    """Part 3B: Disjoint-block residual ΔN retention test (vs matched within-calendar ID shuffle)
    + observation-equation loading contrast (b_L - b_F) and R_h flatness across h={1,4,13,26}."""
    T, N_ent = X.shape
    obs = np.isfinite(X) & np.isfinite(C) & (C >= 0)
    Xm = np.where(obs, X, np.nan)
    Nm = np.where(obs, np.log1p(np.maximum(C, 0.0)), np.nan)

    # Disjoint discovery (first half) and check (second half) blocks
    T_mid = T // 2
    # Prefix-only centering & permanent ranks on discovery block
    pmean_X = cr._top_k_center(Xm, R, K).ravel()
    Xc = Xm - pmean_X[:, None]
    pmean_N = cr._top_k_center(Nm, R, K).ravel()
    Nc = Nm - pmean_N[:, None]

    floors_d = np.sum(np.isfinite(R[:T_mid]), axis=1).astype(float) + 1.0
    pen_d = np.where(np.isfinite(R[:T_mid]), R[:T_mid], floors_d[:, None])
    pr_d = np.mean(pen_d, axis=0)
    pres_d = np.isfinite(R[:T_mid]).mean(axis=0)
    o = np.argsort(pr_d, kind="stable")
    pr_ord = np.empty(N_ent, dtype=np.float64)
    pr_ord[o] = np.arange(1, N_ent + 1, dtype=np.float64)
    edges = cr._band_edges(K, N_ent)
    nb = len(edges) - 1
    band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
    band_of = np.where(pres_d >= 0.5, band_all, -1)
    band_z = np.log(np.clip((np.sqrt(np.maximum(edges[:-1], 1.0) * edges[1:]) - 0.5) / N_ent, cr.Z_CLIP, 1.0))

    # Fixed hash sample capped at 100 entities per inside-K octave (per Astra's screen design)
    rng = np.random.default_rng(seed)
    sel_idx = []
    for b in range(nb - 1):
        ents = np.flatnonzero(band_of == b)
        if ents.size > 100:
            ents = rng.choice(ents, size=100, replace=False)
        sel_idx.append(ents)
    sel = np.sort(np.concatenate(sel_idx))
    band_sel = band_of[sel]

    # Prior activity & prior volatility from discovery block
    with np.errstate(all="ignore"):
        prior_X = np.nanmean(Xc[:T_mid, sel], axis=0)
        dX1_d = np.diff(Xc[:T_mid, sel], axis=0)
        prior_vol = np.nanmedian(np.abs(dX1_d), axis=0)
    prior_X = np.where(np.isfinite(prior_X), prior_X, 0.0)
    prior_vol = np.where(np.isfinite(prior_vol), prior_vol, np.nanmedian(prior_vol))
    # Volatility tertiles within band for matched shuffling
    vol_grp = np.zeros(sel.size, dtype=np.int32)
    for b in range(nb - 1):
        m = band_sel == b
        if m.sum() >= 9:
            q33, q67 = np.quantile(prior_vol[m], [1/3, 2/3])
            vol_grp[m] = (prior_vol[m] > q33).astype(int) + (prior_vol[m] > q67).astype(int)

    # 1. Fit residualization of 4-week dN on [1, dX, prior_X, prior_vol, band_dummies] in discovery block
    h_step = 4
    def build_triples(t_lo, t_hi):
        rows_dX, rows_dN, rows_y, rows_pX, rows_pV, rows_b, rows_vg, rows_t = [], [], [], [], [], [], [], []
        # Non-overlapping or 4-week spaced origins strictly inside [t_lo, t_hi - 2*h_step]
        for t in range(t_lo, t_hi - 2 * h_step, h_step):
            dX = Xc[t + h_step, sel] - Xc[t, sel]
            dN = Nc[t + h_step, sel] - Nc[t, sel]
            y_next = Xc[t + 2 * h_step, sel] - Xc[t + h_step, sel]  # origin strictly AFTER selection window!
            ok = np.isfinite(dX) & np.isfinite(dN) & np.isfinite(y_next)
            if ok.sum() < 20:
                continue
            rows_dX.append(dX[ok]); rows_dN.append(dN[ok]); rows_y.append(y_next[ok])
            rows_pX.append(prior_X[ok]); rows_pV.append(prior_vol[ok])
            rows_b.append(band_sel[ok]); rows_vg.append(vol_grp[ok])
            rows_t.append(np.full(int(ok.sum()), t, dtype=np.int32))
        return (np.concatenate(rows_dX), np.concatenate(rows_dN), np.concatenate(rows_y),
                np.concatenate(rows_pX), np.concatenate(rows_pV), np.concatenate(rows_b),
                np.concatenate(rows_vg), np.concatenate(rows_t))

    dX_d, dN_d, y_d, pX_d, pV_d, b_d, _, _ = build_triples(0, T_mid)
    dX_c, dN_c, y_c, pX_c, pV_c, b_c, vg_c, t_c = build_triples(T_mid, T)

    def design(dX, pX, pV, b):
        cols = [np.ones_like(dX), dX, pX, pV]
        for k in range(nb - 2):
            cols.append((b == k).astype(float))
        return np.column_stack(cols)

    Z_d = design(dX_d, pX_d, pV_d, b_d)
    beta_N = np.linalg.lstsq(Z_d, dN_d, rcond=None)[0]
    beta_Y = np.linalg.lstsq(Z_d, y_d, rcond=None)[0]

    # Evaluate on disjoint CHECK block
    Z_c = design(dX_c, pX_c, pV_c, b_c)
    res_N_c = dN_c - Z_c @ beta_N
    res_Y_c = y_c - Z_c @ beta_Y
    # Partial regression slope & partial correlation in check block
    slope_emp = float(np.dot(res_N_c, res_Y_c) / max(np.dot(res_N_c, res_N_c), 1e-12))
    corr_emp = float(np.corrcoef(res_N_c, res_Y_c)[0, 1])

    # Matched within-calendar, within-(band, vol_grp) identity shuffle (200 draws)
    shuf_corrs = []
    # Pre-group indices by (t, band, vol_grp)
    groups = {}
    for idx_r in range(len(t_c)):
        key = (int(t_c[idx_r]), int(b_c[idx_r]), int(vg_c[idx_r]))
        groups.setdefault(key, []).append(idx_r)
    grp_arrs = [np.array(v, dtype=np.int32) for v in groups.values() if len(v) > 1]

    for _ in range(200):
        rN_sh = res_N_c.copy()
        for g in grp_arrs:
            rN_sh[g] = rN_sh[rng.permutation(g)]
        shuf_corrs.append(float(np.corrcoef(rN_sh, res_Y_c)[0, 1]))
    shuf_q95 = float(np.quantile(shuf_corrs, 0.95))

    # 2. Observation-equation loading contrast (b_L - b_F) and R_h flatness across h={1,4,13,26}
    # Fit S2 on discovery block, simulate matched S2 paths to obtain exact Cov(Δ_h L, Δ_h X) and Σ_h
    p_s2 = cr.estimate_common(Xm[:T_mid], R[:T_mid], K, spec_b=spec_b, refine_drift=False, asymmetry=False, scale_moment="meta")
    hs_test = [h for h in (1, 4, 13, 26) if h < T_mid - 2]

    # Exact analytical S2 latent covariances by band (matched to S2 marginal law!)
    # For band b: Var(Δ_h L) = (sL2_b + jVar_b) * h, Var(Δ_h F) = 2*so2_b + 2*vxi_b*(1 - phi^h), Cov(Δ_h L, Δ_h F) = 0!
    # So Cov(Δ_h L, Δ_h X) = Var(Δ_h L) and Cov(Δ_h F, Δ_h X) = Var(Δ_h F) under S2!
    # Wait: let's compute empirical band-weighted Cov(Δ_h N, Δ_h X), Var(Δ_h X), Var(Δ_h N) on discovery & check!
    def band_covs(t_lo, t_hi):
        c_NX, v_X, v_N, v_L, v_F = [], [], [], [], []
        for h in hs_test:
            dX_h = Xc[t_lo + h:t_hi, sel] - Xc[t_lo:t_hi - h, sel]
            dN_h = Nc[t_lo + h:t_hi, sel] - Nc[t_lo:t_hi - h, sel]
            # Demean within band per lag
            cn_b, vx_b, vn_b, vl_b, vf_b, wb = [], [], [], [], [], []
            for b in range(nb - 1):
                m = band_sel == b
                dx = dX_h[:, m]; dn = dN_h[:, m]
                ok = np.isfinite(dx) & np.isfinite(dn)
                if ok.sum() < 50:
                    continue
                x0 = dx[ok] - np.mean(dx[ok])
                n0 = dn[ok] - np.mean(dn[ok])
                cn_b.append(float(np.mean(x0 * n0)))
                vx_b.append(float(np.mean(x0 * x0)))
                vn_b.append(float(np.mean(n0 * n0)))
                # S2 model-implied Var(dL) and Var(dF) for band b
                ent_m = float(np.nanmedian(prior_X[m])) + float(np.nanmedian(pmean_X[:T_mid]))
                sL2_b = float(cr.sigma_L_of(p_s2, np.array([ent_m]))[0] ** 2)
                jvar_b = float(p_s2.jump_lam * (cr._jump_sd_of(p_s2, np.array([band_z[b]]))[0] ** 2))
                vxi_b = float(cr.v_xi_of(p_s2, np.array([band_z[b]]))[0])
                so2_b = float(cr.sigma_obs_of(p_s2, np.array([band_z[b]]))[0] ** 2)
                vl = (sL2_b + jvar_b) * h
                vf = 2.0 * so2_b + 2.0 * vxi_b * (1.0 - (p_s2.phi ** h))
                # Rescale (vl, vf) gently to match empirical vx_b sum so R_h measures N-residual cleanly
                scale_x = float(np.mean(x0 * x0)) / max(vl + vf, 1e-12)
                vl_b.append(vl * scale_x)
                vf_b.append(vf * scale_x)
                wb.append(float(min(m.sum(), 100)))
            w = np.array(wb) / np.sum(wb)
            c_NX.append(float(np.dot(w, cn_b)))
            v_X.append(float(np.dot(w, vx_b)))
            v_N.append(float(np.dot(w, vn_b)))
            v_L.append(float(np.dot(w, vl_b)))
            v_F.append(float(np.dot(w, vf_b)))
        return np.array(c_NX), np.array(v_X), np.array(v_N), np.array(v_L), np.array(v_F)

    cNX_d, vX_d, vN_d, vL_d, vF_d = band_covs(0, T_mid)
    cNX_c, vX_c, vN_c, vL_c, vF_c = band_covs(T_mid, T)

    # Solve A b = c where A = [vL, vF] (since Cov(dL, dX)=vL, Cov(dF, dX)=vF)
    A_d = np.column_stack([vL_d, vF_d])
    b_hat = np.linalg.lstsq(A_d, cNX_d, rcond=None)[0]  # [b_L, b_F]
    b_L, b_F = float(b_hat[0]), float(b_hat[1])
    delta = b_L - b_F

    # Residual variances R_h = Var(dN_h) - (b_L^2 * vL_h + b_F^2 * vF_h) on CHECK block
    R_h_d = vN_d - (b_L ** 2 * vL_d + b_F ** 2 * vF_d)
    R_h_c = vN_c - (b_L ** 2 * vL_c + b_F ** 2 * vF_c)
    two_tau2 = float(np.mean(R_h_d))
    ratios_c = (R_h_c / two_tau2).tolist() if two_tau2 > 1e-9 else [float("nan")] * len(hs_test)
    r_max_min = float(R_h_c[-1] / R_h_c[0]) if (R_h_c[0] > 1e-9 and R_h_c[-1] > 0) else float("nan")

    # Entity-bootstrap 90% CI on delta = b_L - b_F and R_h slope (60 draws over sampled entities)
    boot_delta, boot_r_ratio = [], []
    for _ in range(60):
        e_draw = rng.integers(0, sel.size, size=sel.size)
        sub = sel[e_draw]
        c_b, vn_b, vl_b, vf_b = [], [], [], []
        for idx_h, h in enumerate(hs_test):
            dx = Xc[h:T_mid, sub] - Xc[:T_mid - h, sub]
            dn = Nc[h:T_mid, sub] - Nc[:T_mid - h, sub]
            ok = np.isfinite(dx) & np.isfinite(dn)
            x0 = dx[ok] - np.mean(dx[ok]); n0 = dn[ok] - np.mean(dn[ok])
            c_b.append(float(np.mean(x0 * n0)))
            vn_b.append(float(np.mean(n0 * n0)))
            vx_now = float(np.mean(x0 * x0))
            frac_L = vL_d[idx_h] / max(vX_d[idx_h], 1e-12)
            vl_b.append(vx_now * frac_L)
            vf_b.append(vx_now * (1.0 - frac_L))
        Ab = np.column_stack([vl_b, vf_b])
        bb = np.linalg.lstsq(Ab, np.array(c_b), rcond=None)[0]
        boot_delta.append(float(bb[0] - bb[1]))
        rb = np.array(vn_b) - (bb[0] ** 2 * np.array(vl_b) + bb[1] ** 2 * np.array(vf_b))
        if rb[0] > 1e-9 and rb[-1] > 0:
            boot_r_ratio.append(float(rb[-1] / rb[0]))

    return dict(
        n_sampled_entities=int(sel.size),
        check_partial_slope=slope_emp,
        check_partial_corr=corr_emp,
        shuffle_q95_corr=shuf_q95,
        beats_shuffle_95=bool(corr_emp > shuf_q95),
        b_L=b_L,
        b_F=b_F,
        delta_bL_minus_bF=delta,
        delta_ci90=[float(np.quantile(boot_delta, 0.05)), float(np.quantile(boot_delta, 0.95))],
        hs=hs_test,
        R_h_discovery=R_h_d.tolist(),
        R_h_check=R_h_c.tolist(),
        two_tau2_disc=two_tau2,
        R_h_check_over_2tau2=ratios_c,
        R_last_over_R1_check=r_max_min,
        R_ratio_ci90=[float(np.quantile(boot_r_ratio, 0.05)), float(np.quantile(boot_r_ratio, 0.95))] if boot_r_ratio else [None, None],
        flat_tau_pass=bool(two_tau2 > 0 and all(0.8 <= v <= 1.2 for v in ratios_c) and (not math.isnan(r_max_min)) and r_max_min <= 1.25),
    )


def main():
    t0 = time.time()
    results = {"attribution": {}, "volume_forecast_screen": {}}
    print("=== SCREEN S3A: EXACT ADDITIVE N/E ATTRIBUTION (ZERO SCALARS) ===")
    print(f"{'Panel':<24} | {'D':>7} {'D_N':>7} {'D_E':>7} | {'D_N-0.6D [90% CI]':>24} | {'Cov_xy (N / E)':>22} | {'m12 (N / E)':>18}")
    print("-" * 124)
    for pn, cfg in PANELS.items():
        data, sb = load_cached(pn)
        X, R, C, K = data["X"], data["R"], data["C"], int(data["K"])
        att = compute_exact_ne_attribution(X, R, C, K, cfg)
        results["attribution"][pn] = att
        pt, ci = att["point"], att["ci90"]
        print(f"{pn:<24} | {pt['D']:+7.3f} {pt['D_N']:+7.3f} {pt['D_E']:+7.3f} | "
              f"{pt['D_N_minus_06D']:+6.3f} [{ci['D_N_minus_06D'][0]:+6.3f},{ci['D_N_minus_06D'][1]:+6.3f}] | "
              f"{pt['cov_xy']:+.3f} ({pt['cov_x_yN']:+.3f}/{pt['cov_x_yE']:+.3f}) | "
              f"{pt['m12']:+.3f} ({pt['m12_N']:+.3f}/{pt['m12_E']:+.3f})")

    print("\n=== SCREEN S3B: INCREMENTAL VOLUME RETENTION & OBSERVATION-EQUATION FLATNESS ===")
    for pn, cfg in PANELS.items():
        data, sb = load_cached(pn)
        X, R, C, K = data["X"], data["R"], data["C"], int(data["K"])
        vf = compute_incremental_volume_screen(X, R, C, K, spec_b=sb if cfg["spec_b"] else None)
        results["volume_forecast_screen"][pn] = vf
        print(f"  {pn:<24}: partial_r={vf['check_partial_corr']:+.4f} vs shuf_q95={vf['shuffle_q95_corr']:+.4f} "
              f"(beats={vf['beats_shuffle_95']}) | b_L={vf['b_L']:.3f}, b_F={vf['b_F']:.3f}, "
              f"delta={vf['delta_bL_minus_bF']:+.3f} [{vf['delta_ci90'][0]:+.3f},{vf['delta_ci90'][1]:+.3f}]")
        print(f"    R_h check (h={vf['hs']}): {[round(v,4) for v in vf['R_h_check']]} | "
              f"R_h/2tau2={[round(v,2) for v in vf['R_h_check_over_2tau2']]} | R_last/R1={vf['R_last_over_R1_check']:.2f} | flat_pass={vf['flat_tau_pass']}")

    # Evaluate Go/No-Go on Reddit
    red = ["reddit_comments_ext", "reddit_submissions_long"]
    attr_go = all(results["attribution"][pn]["ci90"]["D_N_minus_06D"][0] >= 0.0 for pn in red)
    fcst_go = all(
        results["volume_forecast_screen"][pn]["beats_shuffle_95"] and
        results["volume_forecast_screen"][pn]["delta_ci90"][0] > 0.0 and
        results["volume_forecast_screen"][pn]["flat_tau_pass"]
        for pn in red
    )
    results["summary"] = {
        "substantive_attribution_go_both_reddit": bool(attr_go),
        "volume_forecast_go_both_reddit": bool(fcst_go),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    print(f"\n>>> SCREEN S3 VERDICT: Substantive Attribution Go={attr_go} | Forecast Volume Go={fcst_go} ({time.time()-t0:.1f}s) <<<")
    OUT.write_text(json.dumps(results, indent=2))
    print(f"Saved {OUT}")


if __name__ == "__main__":
    main()
