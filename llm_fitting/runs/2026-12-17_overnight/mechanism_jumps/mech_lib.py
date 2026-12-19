#!/usr/bin/env python3
"""Goal 2 library: rare lasting jumps vs persistent between-outlet heterogeneity.

One code path for data and simulated worlds (see PREDICTIONS.md, written before any run).
Leaves llm_fitting/common_rankdiff.py and every shared script untouched; the heterogeneity
world is a subclass of CommonState defined here.
"""
from __future__ import annotations

import math
import sys
import warnings
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model/round10_council"))

import common_rankdiff as cr  # noqa: E402
import round3_gold_benchmark as gold  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402

IQR_SD = 1.349
MAD_SD = 0.6745

# Feasible horizons per panel length (declared in PREDICTIONS.md)
P0_HS = (1, 4, 13, 26, 52)
S1_HS = (4, 13, 26)
S2_HS = (13, 26)
S3_HS = (1, 4, 13, 26)


# --------------------------------------------------------------------------- #
# Fitting (the paper's P4 and the recorded A3 ablation, via the Suite A helper)
# --------------------------------------------------------------------------- #
def fit_p4_a3(X, R, K, floors, sb):
    """P4_m3_9sc and A3_s2var exactly as parsimony_fit_helper.fit_all_arms builds them.
    The helper is called with its arm list cut to these two and with the Gaussian-innovation
    base fit (used only by A5) skipped; nothing else changes."""
    keep = {"P4_m3_9sc", "A3_s2var"}
    saved_arms, saved_est = pfh.ARMS, cr.estimate_common

    def est_wrap(*a, **kw):
        if kw.get("innov_mode") == "gaussian":
            return None
        return saved_est(*a, **kw)

    try:
        pfh.ARMS = [a for a in saved_arms if a[0] in keep]
        cr.estimate_common = est_wrap
        arms = pfh.fit_all_arms(X, R, K, floors=floors, spec_b=sb)
    finally:
        pfh.ARMS = saved_arms
        cr.estimate_common = saved_est
    return arms["P4_m3_9sc"], arms["A3_s2var"]


def world_ready(p, X, cfg):
    """Suite A Goal 1 protocol: deconvolved first-block starting ladder, drift refined on it."""
    T = X.shape[0]
    nb = T // cfg["block"]
    start = T - nb * cfg["block"]
    m_blk0 = gold.wmean(X, start, start + cfg["block"], min(cfg["pres"], 0.75))
    with np.errstate(all="ignore"):
        m_all = np.nanmean(X, axis=0)
    fill_v = float(np.nanmin(m_all))
    m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))
    L0_dec = cr.deconvolve_starting_ladder(p, m_blk0, block=cfg["block"], iters=5)
    dz_d, dg_d, _ = cr._refine_drift_smooth(p, L0_dec)
    return cr.replace(p, drift_z=dz_d, drift_g=dg_d), L0_dec


def planted_jump_share(p) -> float:
    """Share of top-K weekly lasting variance carried by jumps (mean over ranks 1..K)."""
    if p.jump_lam <= 0 or p.jump_c <= 0:
        return 0.0
    k = np.arange(1, p.K + 1, dtype=float)
    z = np.log(np.clip((k - 0.5) / p.N, cr.Z_CLIP, 1.0))
    jv = p.jump_lam * p.jump_c * cr._jump_scale_of(p.b_xi, z, p.z_K) ** 2
    core = np.full_like(jv, p.sigma_L0 ** 2)  # beta = 0 in P4
    return float(np.mean(jv) / np.mean(jv + core))


# --------------------------------------------------------------------------- #
# Worlds
# --------------------------------------------------------------------------- #
class HState(cr.CommonState):
    """P4's layers with the jump variance folded into Gaussian diffusion (same rank law) and a
    persistent lognormal multiplier u_i on ALL lasting volatility (independent of v_i, E[u^2] = 1,
    SD of log u^2 = s_L). s_L = 0 is the smooth null W0."""

    def __init__(self, p, L0, rng, fold_lamc: float, s_L: float, rng_u):
        self.fold_lamc = float(fold_lamc)
        self.s_L = float(s_L)
        self.rng_u = rng_u
        super().__init__(p, L0, rng)
        self.u = self._draw_u(self.N, normalize=True)

    def _draw_u(self, n: int, normalize: bool = False) -> np.ndarray:
        if self.s_L <= 0.0:
            return np.ones(n)
        g = np.clip(self.rng_u.standard_normal(n), -3.0, 3.0)
        if normalize:
            u2 = np.exp(self.s_L * g)
            u2 = u2 / np.mean(u2)
        else:
            u2 = np.exp(self.s_L * g - 0.5 * self.s_L ** 2)
        return np.sqrt(u2)

    def step_lasting(self) -> None:
        p, rng, N = self.p, self.rng, self.N
        prank, zp = self._ranks_and_z()
        sL = cr.sigma_L_of(p, self.L)
        g = np.interp(zp, p.drift_z, p.drift_g)
        self.L = self.L + g + sL * self.u * self._draw_innov(N)
        if self.fold_lamc > 0.0:
            self.L = self.L + math.sqrt(self.fold_lamc) * cr._jump_scale_of(p.b_xi, zp, p.z_K) * self.u * rng.standard_normal(N)
        if p.jump_lam > 0.0 and p.jump_c > 0.0:  # not used by H worlds (jump_lam = 0), kept generic
            hit = rng.random(N) < p.jump_lam
            nh = int(hit.sum())
            if nh:
                self.L[hit] = self.L[hit] + cr._jump_sd_of(p, zp[hit]) * cr._draw_jump_unit(p, rng, nh)
        ex = (prank > p.K) & (rng.random(N) < p.lam_exit)
        ne = int(ex.sum())
        if ne:
            self.L[ex] = p.bottom_pool[rng.integers(0, p.bottom_pool.size, ne)]
            self.xi[ex] = 0.0
            self.ids[ex] = np.arange(self.next_id, self.next_id + ne)
            self.next_id += ne
            if p.s_vol > 0:
                self.v[ex] = self._draw_v(ne)
                self.sqv_pass[ex] = np.sqrt(self.v[ex])
            self.u[ex] = self._draw_u(ne)


def simulate_H(p_fold, L0, T, seed, fold_lamc, s_L):
    rng = np.random.default_rng(seed)
    st = HState(p_fold, L0, rng, fold_lamc, s_L, np.random.default_rng(seed + 1_000_003))
    Xs = np.empty((T, st.N))
    Rs = np.full((T, st.N), np.nan)
    ids = np.empty((T, st.N), dtype=np.int64)
    for t in range(T):
        x = st.step(apply_absence=True)
        Xs[t] = x
        ids[t] = st.ids
        ok = np.flatnonzero(np.isfinite(x))
        if ok.size:
            o = ok[np.argsort(-x[ok], kind="stable")]
            Rs[t, o] = np.arange(1, o.size + 1, dtype=float)
    return Xs, Rs, ids


def make_world(kind: str, p4w, a3w, L0_p4, L0_a3, lam=None, s_L=None):
    """Returns a callable seed -> (X, R, floors, ids)."""
    lamc = float(p4w.jump_lam * p4w.jump_c)

    def _fl(R):
        return np.sum(np.isfinite(R), axis=1).astype(float) + 1.0

    if kind == "A3":
        def sim(seed):
            X, R, ids = cr.simulate_common_panel(a3w, L0_a3, T_sim=sim.T, seed=seed, apply_absence=True)
            return X, R, _fl(R), ids
    elif kind == "J":
        pj = p4w if (lam is None or abs(lam - p4w.jump_lam) < 1e-15) else cr.replace(p4w, jump_lam=float(lam), jump_c=lamc / float(lam))

        def sim(seed):
            X, R, ids = cr.simulate_common_panel(pj, L0_p4, T_sim=sim.T, seed=seed, apply_absence=True)
            return X, R, _fl(R), ids
    elif kind == "H":
        p_fold = cr.replace(p4w, jump_lam=0.0, jump_c=0.0)

        def sim(seed):
            X, R, ids = simulate_H(p_fold, L0_p4, sim.T, seed, lamc, float(s_L or 0.0))
            return X, R, _fl(R), ids
    else:
        raise ValueError(kind)
    sim.T = None
    return sim


# --------------------------------------------------------------------------- #
# Statistics (identical for data and worlds)
# --------------------------------------------------------------------------- #
def entity_setup(X, R, floors, K, ids=None):
    X = np.asarray(X, dtype=np.float64)
    R = np.asarray(R, dtype=np.float64)
    floors = np.asarray(floors, dtype=np.float64)
    T, N = X.shape
    pen = np.where(np.isfinite(R), R, floors[:, None])
    rperm = pen.mean(axis=0)
    pres = np.isfinite(R).mean(axis=0)
    pr_ord = np.empty(N)
    pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, N + 1)
    edges = cr._band_edges(K, N)
    nb = len(edges) - 1
    band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
    band_of = np.where(pres >= 0.5, band_all, -1)
    Xc = X - cr._top_k_center(X, R, K)
    idx = np.flatnonzero((band_of >= 0) & (band_of < nb - 1))
    ide = None if ids is None else np.asarray(ids)[:, idx]
    return dict(Xe=Xc[:, idx], bands=band_of[idx], pr=pr_ord[idx], N=N, T=T, ids=ide)


def demeaned_increments(es, h):
    Xe, bands = es["Xe"], es["bands"]
    d = Xe[h:] - Xe[:-h]
    if es["ids"] is not None:
        d[es["ids"][h:] != es["ids"][:-h]] = np.nan
    out = np.full_like(d, np.nan)
    df = 0.0
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for b in np.unique(bands):
            sel = bands == b
            dd = d[:, sel]
            cnt = np.isfinite(dd).sum(axis=1)
            ok_t = cnt >= 5
            mu = np.nanmean(dd, axis=1, keepdims=True)
            dm = dd - mu
            dm[~ok_t] = np.nan
            out[:, sel] = dm
            df += float(np.sum(cnt[ok_t] - 1.0))
    return out, df


def _ratio(v, df=None):
    v = v[np.isfinite(v)]
    if v.size < 50:
        return np.nan
    var = float(np.sum(v * v) / df) if df else float(np.var(v))
    q25, q75 = np.quantile(v, [0.25, 0.75])
    iv = ((q75 - q25) / IQR_SD) ** 2
    return var / iv if iv > 0 else np.nan


def p0_stat(dm, df):
    return _ratio(dm.ravel(), df)


def s1_parts(dm, h, min_vals=8):
    """Own-scale standardized non-overlapping increments: z and their entity index."""
    Th, n = dm.shape
    absd = np.abs(dm)
    rows = np.arange(Th)
    zs, es = [], []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for t in range(0, Th, h):
            m = np.abs(rows - t) >= h
            if m.sum() < min_vals:
                continue
            sub = absd[m]
            cnt = np.isfinite(sub).sum(axis=0)
            scale = np.nanmedian(sub, axis=0) / MAD_SD
            tgt = dm[t]
            ok = np.isfinite(tgt) & (cnt >= min_vals) & np.isfinite(scale) & (scale > 1e-8)
            if ok.any():
                zs.append(tgt[ok] / scale[ok])
                es.append(np.flatnonzero(ok))
    if not zs:
        return np.array([]), np.array([], dtype=int)
    return np.concatenate(zs), np.concatenate(es)


def s1_from_z(z, w=None):
    """Var(z)/(IQR/1.349)^2 and P(|z|>4), optionally with integer bootstrap weights."""
    if z.size < 50:
        return np.nan, np.nan
    if w is None:
        q25, q75 = np.quantile(z, [0.25, 0.75])
        var = float(np.var(z))
        p4 = float(np.mean(np.abs(z) > 4.0))
    else:
        o = np.argsort(z)
        zs, ws = z[o], w[o].astype(float)
        cw = np.cumsum(ws)
        tot = cw[-1]
        q25 = zs[np.searchsorted(cw, 0.25 * tot)]
        q75 = zs[np.searchsorted(cw, 0.75 * tot)]
        mu = float(np.sum(ws * zs) / tot)
        var = float(np.sum(ws * (zs - mu) ** 2) / tot)
        p4 = float(np.sum(ws * (np.abs(zs) > 4.0)) / tot)
    iv = ((q75 - q25) / IQR_SD) ** 2
    return (var / iv if iv > 0 else np.nan), p4


def s2_parts(dm, h):
    Th, n = dm.shape
    grid = np.arange(0, Th, h)
    G = dm[grid]
    full = np.all(np.isfinite(G), axis=0)
    G2 = G[:, full] ** 2
    with np.errstate(all="ignore"):
        C = G2.max(axis=0) / G2.sum(axis=0)
    C = C[np.isfinite(C)]
    return C, int(grid.size)


def s3_parts(dm, h, T, pr_e, N):
    Th = dm.shape[0]
    mid = T // 2
    g1 = np.arange(0, Th, h)
    g1 = g1[g1 + h <= mid]
    g2 = np.arange(mid + 1, Th, h)
    if g1.size < 2 or g2.size < 2:
        return None
    A1, A2 = dm[g1], dm[g2]
    n1 = np.isfinite(A1).sum(axis=0)
    n2 = np.isfinite(A2).sum(axis=0)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        m1 = np.nanmean(A1 * A1, axis=0)
        m2 = np.nanmean(A2 * A2, axis=0)
    ok = (n1 >= 2) & (n2 >= 2) & (m1 > 1e-12) & (m2 > 1e-12)
    if ok.sum() < 50:
        return None
    l1, l2 = np.log(m1[ok]), np.log(m2[ok])
    z = np.log(np.clip((pr_e[ok] - 0.5) / N, cr.Z_CLIP, 1.0))
    A = np.column_stack([np.ones_like(z), z, z * z])
    r1 = l1 - A @ np.linalg.lstsq(A, l1, rcond=None)[0]
    r2 = l2 - A @ np.linalg.lstsq(A, l2, rcond=None)[0]
    return r1, r2, int(g1.size), int(g2.size)


def s3_from(r1, r2):
    c = float(np.mean(r1 * r2))
    corr = float(np.corrcoef(r1, r2)[0, 1])
    return corr, math.sqrt(max(c, 0.0))


def all_stats(X, R, floors, K, ids=None, p0_hs=P0_HS, full=True, keep_parts=False):
    """Every statistic of PREDICTIONS.md. full=False computes P0 only (calibration)."""
    es = entity_setup(X, R, floors, K, ids)
    T = es["T"]
    out = {"n_entities": int(es["Xe"].shape[1]), "P0": {}, "S1": {}, "S1_p4": {}, "S2": {}, "S2_n": {},
           "S3": {}, "S3_s": {}, "S3_n": {}}
    parts = {}
    hs_needed = sorted(set([h for h in p0_hs if h < T - 1]) | (set(S1_HS) | set(S2_HS) | set(S3_HS) if full else set()))
    for h in hs_needed:
        if h >= T - 1:
            continue
        dm, df = demeaned_increments(es, h)
        if h in p0_hs:
            out["P0"][str(h)] = p0_stat(dm, df)
            if keep_parts:
                parts[("P0", h)] = (dm, df)
        if not full:
            continue
        if h in S1_HS:
            z, ent = s1_parts(dm, h)
            if z.size >= 50:
                r, p4 = s1_from_z(z)
                out["S1"][str(h)] = r
                out["S1_p4"][str(h)] = p4
                if keep_parts:
                    parts[("S1", h)] = (z, ent)
        if h in S2_HS:
            C, n = s2_parts(dm, h)
            if n >= 3 and C.size >= 50:
                out["S2"][str(h)] = float(n * np.mean(C))
                out["S2_n"][str(h)] = n
                if keep_parts:
                    parts[("S2", h)] = (C, n)
        if h in S3_HS:
            r = s3_parts(dm, h, T, es["pr"], es["N"])
            if r is not None:
                corr, s = s3_from(r[0], r[1])
                out["S3"][str(h)] = corr
                out["S3_s"][str(h)] = s
                out["S3_n"][str(h)] = [r[2], r[3]]
                if keep_parts:
                    parts[("S3", h)] = (r[0], r[1])
    hl = 52 if "52" in out["P0"] else (26 if "26" in out["P0"] else None)
    if hl is not None and "13" in out["P0"] and np.isfinite(out["P0"][str(hl)]) and np.isfinite(out["P0"]["13"]):
        out["S0"] = float(math.log(out["P0"][str(hl)]) - math.log(out["P0"]["13"]))
        out["S0_h"] = [13, hl]
    if keep_parts:
        return out, parts, es
    return out


def calib_target(p0: dict) -> float:
    vals = [math.log(p0[k]) for k in ("13", "26", "52") if k in p0 and np.isfinite(p0[k]) and p0[k] > 0]
    return float(np.mean(vals)) if vals else np.nan


def bootstrap_data(out, parts, es, B=200, seed=12345):
    """Entity bootstrap of the data statistics (entities resampled with replacement)."""
    rng = np.random.default_rng(seed)
    n_e = es["Xe"].shape[1]
    W = rng.multinomial(n_e, np.full(n_e, 1.0 / n_e), size=B)  # (B, n_e) entity weights
    res = {}
    p0_draws = {}
    for key, val in parts.items():
        kind, h = key
        draws = []
        if kind == "P0" and h in (13, 26, 52):
            dm, df = val
            ratio_n = df / max(np.isfinite(dm).sum(), 1)
            for b in range(B):
                w = W[b]
                cols = np.repeat(np.arange(n_e), w)
                v = dm[:, cols].ravel()
                v = v[np.isfinite(v)]
                q25, q75 = np.quantile(v, [0.25, 0.75])
                var = float(np.sum(v * v) / (v.size * ratio_n))
                draws.append(var / (((q75 - q25) / IQR_SD) ** 2))
        elif kind == "S1":
            z, ent = val
            for b in range(B):
                r, _ = s1_from_z(z, W[b][ent])
                draws.append(r)
        elif kind == "S2":
            C, n = val
            # C is over entities with full increments; resample them directly
            idx = rng.integers(0, C.size, size=(B, C.size))
            draws = list(n * C[idx].mean(axis=1))
        elif kind == "S3":
            r1, r2 = val
            idx = rng.integers(0, r1.size, size=(B, r1.size))
            for b in range(B):
                draws.append(float(np.corrcoef(r1[idx[b]], r2[idx[b]])[0, 1]))
        else:
            continue
        a = np.asarray(draws, float)
        res[f"{kind}|{h}"] = dict(lo=float(np.nanpercentile(a, 5)), hi=float(np.nanpercentile(a, 95)),
                                  sd=float(np.nanstd(a)))
        if kind == "P0":
            p0_draws[h] = a
    hl = 52 if 52 in p0_draws else (26 if 26 in p0_draws else None)
    if hl is not None and 13 in p0_draws:
        s0 = np.log(p0_draws[hl]) - np.log(p0_draws[13])
        res["S0"] = dict(lo=float(np.nanpercentile(s0, 5)), hi=float(np.nanpercentile(s0, 95)), sd=float(np.nanstd(s0)))
    return res
