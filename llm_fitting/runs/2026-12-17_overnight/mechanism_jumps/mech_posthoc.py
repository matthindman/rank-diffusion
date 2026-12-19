#!/usr/bin/env python3
"""POST HOC extensions of Goal 2 (written after the pre-registered runs had started and the
Facebook/Instagram results were seen; everything here is exploratory and labelled so).

Adds:
  * S4(h): sign persistence of consecutive non-overlapping h-increments (lag 1 and lag 2),
    a direct test for persistent between-outlet TREND differences (a rival the pre-registered
    worlds do not contain);
  * worlds with ONE volatility trait for all movement: Hc (W0 + lasting multiplier sqrt(v_i),
    zero new parameters), P4c (P4 with the model's own gamma_L = 1 option: core lasting
    diffusion scaled by sqrt(v_i), jumps homogeneous), P4v (P4 with core AND jumps scaled by
    sqrt(v_i));
  * extended calibration grids for J (lambda down to 1/6400 per week) and H (s_L up to 5).
mech_lib.py (the pre-registered code) is not changed.
"""
from __future__ import annotations

import math
import warnings

import numpy as np

import mech_lib as ml

cr = ml.cr


def s4_parts(dm, h):
    """Pooled correlation of consecutive (lag 1) and once-removed (lag 2) non-overlapping h-increments."""
    Th = dm.shape[0]
    grid = np.arange(0, Th, h)
    G = dm[grid]
    out = {}
    for lag in (1, 2):
        if G.shape[0] <= lag:
            continue
        a, b = G[:-lag].ravel(), G[lag:].ravel()
        ok = np.isfinite(a) & np.isfinite(b)
        if ok.sum() < 50:
            continue
        out[lag] = float(np.corrcoef(a[ok], b[ok])[0, 1])
    return out


def s4_stats(X, R, floors, K, ids=None, hs=(13, 26)):
    es = ml.entity_setup(X, R, floors, K, ids)
    T = es["T"]
    res = {}
    for h in hs:
        if 3 * h >= T:
            continue
        dm, _ = ml.demeaned_increments(es, h)
        for lag, v in s4_parts(dm, h).items():
            res[f"{h}|lag{lag}"] = v
    return res


class CoupledHState(ml.HState):
    """W0 with lasting volatility multiplier u_i = sqrt(v_i): the same persistent trait that scales the
    passing swing and observation noise now scales lasting movement too (zero new parameters)."""

    def __init__(self, p, L0, rng, fold_lamc, rng_u):
        super().__init__(p, L0, rng, fold_lamc, 0.0, rng_u)
        self.u = np.sqrt(self.v)

    def step_lasting(self) -> None:
        ids_before = self.ids.copy()
        super().step_lasting()
        reb = self.ids != ids_before
        if reb.any():
            self.u[reb] = np.sqrt(self.v[reb])


class P4vState(cr.CommonState):
    """P4 with core diffusion AND jumps scaled by sqrt(v_i) (one volatility trait for all movement)."""

    def step_lasting(self) -> None:
        p, rng, N = self.p, self.rng, self.N
        prank, zp = self._ranks_and_z()
        u = np.sqrt(self.v)
        sL = cr.sigma_L_of(p, self.L)
        g = np.interp(zp, p.drift_z, p.drift_g)
        self.L = self.L + g + sL * u * self._draw_innov(N)
        if p.jump_lam > 0.0 and p.jump_c > 0.0:
            hit = rng.random(N) < p.jump_lam
            nh = int(hit.sum())
            if nh:
                self.L[hit] = self.L[hit] + cr._jump_sd_of(p, zp[hit]) * u[hit] * cr._draw_jump_unit(p, rng, nh)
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


def _run_state(st, T):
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
    fl = np.sum(np.isfinite(Rs), axis=1).astype(float) + 1.0
    return Xs, Rs, fl, ids


def make_posthoc_world(kind, p4w, L0):
    lamc = float(p4w.jump_lam * p4w.jump_c)
    if kind == "Hc":
        p_fold = cr.replace(p4w, jump_lam=0.0, jump_c=0.0)

        def sim(seed):
            rng = np.random.default_rng(seed)
            st = CoupledHState(p_fold, L0, rng, lamc, np.random.default_rng(seed + 1_000_003))
            return _run_state(st, sim.T)
    elif kind == "P4c":
        pc = cr.replace(p4w, gamma_L=1.0)

        def sim(seed):
            X, R, ids = cr.simulate_common_panel(pc, L0, T_sim=sim.T, seed=seed, apply_absence=True)
            return X, R, np.sum(np.isfinite(R), axis=1).astype(float) + 1.0, ids
    elif kind == "P4v":
        def sim(seed):
            rng = np.random.default_rng(seed)
            st = P4vState(p4w, L0, rng)
            return _run_state(st, sim.T)
    else:
        raise ValueError(kind)
    sim.T = None
    return sim


def s5_retention(X, R, floors, K, ids=None, h=13, Ls=(26, 52), zcut=3.0, min_vals=8):
    """POST HOC S5: are big moves lasting? For non-overlapping h-increments d_t (band-week demeaned),
    the own-scale z of S1, and the demeaned change from t to t+h+L, D_t: slope_big = sum d D / sum d^2 over
    moves with |z| > zcut, slope_all over all moves, and their ratio. Permanent jumps make big moves MORE
    lasting than typical ones (ratio > 1); fading surges make them LESS lasting (ratio < 1); a pure scale
    mixture leaves the ratio near the smooth world's."""
    es = ml.entity_setup(X, R, floors, K, ids)
    T = es["T"]
    dm, _ = ml.demeaned_increments(es, h)
    Th = dm.shape[0]
    absd = np.abs(dm)
    rows = np.arange(Th)
    out = {}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        zt = {}
        for t in range(0, Th, h):
            m = np.abs(rows - t) >= h
            if m.sum() < min_vals:
                continue
            sub = absd[m]
            cnt = np.isfinite(sub).sum(axis=0)
            scale = np.nanmedian(sub, axis=0) / ml.MAD_SD
            z = dm[t] / scale
            z[~((cnt >= min_vals) & np.isfinite(scale) & (scale > 1e-8))] = np.nan
            zt[t] = z
        for L in Ls:
            if h + L >= T - 1:
                continue
            dL, _ = ml.demeaned_increments(es, h + L)
            ds, Ds, zs = [], [], []
            miss_up = miss_dn = n_up0 = n_dn0 = 0
            for t, z in zt.items():
                if t >= dL.shape[0]:
                    continue
                ok0 = np.isfinite(z) & np.isfinite(dm[t])
                bu = ok0 & (z > zcut)
                bd = ok0 & (z < -zcut)
                n_up0 += int(bu.sum()); n_dn0 += int(bd.sum())
                miss_up += int((bu & ~np.isfinite(dL[t])).sum()); miss_dn += int((bd & ~np.isfinite(dL[t])).sum())
                ok = ok0 & np.isfinite(dL[t])
                ds.append(dm[t][ok]); Ds.append(dL[t][ok]); zs.append(z[ok])
            if not ds:
                continue
            d, D, z = np.concatenate(ds), np.concatenate(Ds), np.concatenate(zs)
            big = np.abs(z) > zcut
            if big.sum() < 30:
                continue
            sa = float(np.sum(d * D) / np.sum(d * d))
            sb = float(np.sum(d[big] * D[big]) / np.sum(d[big] * d[big]))
            up, dn = big & (d > 0), big & (d < 0)
            s_up = float(np.sum(d[up] * D[up]) / np.sum(d[up] * d[up])) if up.sum() >= 15 else float("nan")
            s_dn = float(np.sum(d[dn] * D[dn]) / np.sum(d[dn] * d[dn])) if dn.sum() >= 15 else float("nan")
            mid = (np.abs(z) > 1.0) & (np.abs(z) <= 2.0)
            s_mid = float(np.sum(d[mid] * D[mid]) / np.sum(d[mid] * d[mid])) if mid.sum() >= 30 else float("nan")
            out[f"{L}"] = dict(slope_all=sa, slope_big=sb, ratio=sb / sa if sa != 0 else float("nan"),
                               slope_big_up=s_up, slope_big_down=s_dn, slope_mid=s_mid,
                               n_big=int(big.sum()), n_up=int(up.sum()), n_down=int(dn.sum()), n_all=int(d.size),
                               miss_frac_up=miss_up / max(n_up0, 1), miss_frac_down=miss_dn / max(n_dn0, 1))
    return out
