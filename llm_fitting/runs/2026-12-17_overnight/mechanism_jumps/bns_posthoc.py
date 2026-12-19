#!/usr/bin/env python3
"""POST HOC (2026-12-17 ~21:35 JST; not in PREDICTIONS.md). Jump-robust variance decomposition in the
style of Barndorff-Nielsen & Shephard (2004, 2006): per outlet, realized variance RV = sum r_k^2 and
bipower variation BV = (pi/2) sum |r_k||r_{k-1}| over consecutive non-overlapping h-week increments
(band-week demeaned, the pre-registered frame). BV is robust to jumps and, unlike the pooled Var/IQR
ratio, invariant to a static per-outlet scale and robust to slowly varying volatility, so
RJ = 1 - BV/RV estimates the share of variance in abrupt moves outlet by outlet. Also: the share of
variance in moves beyond 4 local sigmas (sigma_i^2 = BV_i / pairs_i), split by sign, and the signed
variation (RS+ - RS-)/RV. Read against the same quantities on simulated worlds (passing swing and
observation noise bias BV/RV mechanically; the worlds carry the same layers).

Worlds: P4, Jstar, W0, Hstar, P4v (as in shape_worlds.py) and SV: W0 with a time-varying multiplier on
lasting volatility, log u^2 an AR(1) with weekly coefficient 0.98 (declared, not fitted) and stationary SD
s_a calibrated on the pre-registered target (mean log P0 over h = 13..52) on a grid, 2 seeds.

usage: python -u bns_posthoc.py <panel> [--n 5] [--data-only]
"""
from __future__ import annotations

import argparse
import json
import math
import time
import warnings
from pathlib import Path

import numpy as np

warnings.simplefilter("ignore")
import mech_lib as ml  # noqa: E402
import mech_posthoc as mp  # noqa: E402
import shape_posthoc as sp  # noqa: E402
from run_panel import _jsonable, _interp_cross  # noqa: E402

cr, gold = ml.cr, ml.gold
HERE = Path(__file__).resolve().parent
PHI_SV = 0.98
SA_GRID = [0.0, 1.0, 2.0, 3.0, 4.0]


def bns_stats(es, h, c=4.0, min_pairs=4):
    dm, _ = ml.demeaned_increments(es, h)
    Rk = dm[0::h]
    if Rk.shape[0] < 3:
        return None
    a, b = Rk[1:], Rk[:-1]
    ok = np.isfinite(a) & np.isfinite(b)
    A = np.where(ok, a, 0.0)
    B = np.where(ok, b, 0.0)
    npair = ok.sum(axis=0)
    keep = npair >= min_pairs
    if keep.sum() < 50:
        return None
    A, B, npair = A[:, keep], B[:, keep], npair[keep]
    rv = 0.5 * np.sum(A * A + B * B, axis=0)
    bv = (math.pi / 2.0) * np.sum(np.abs(A) * np.abs(B), axis=0)
    pos = 0.5 * np.sum(np.where(A > 0, A * A, 0.0) + np.where(B > 0, B * B, 0.0), axis=0)
    neg = rv - pos
    sig = np.sqrt(np.maximum(bv / npair, 1e-18))
    big_up = 0.5 * np.sum(np.where(A > c * sig, A * A, 0.0) + np.where(B > c * sig, B * B, 0.0), axis=0)
    big_dn = 0.5 * np.sum(np.where(A < -c * sig, A * A, 0.0) + np.where(B < -c * sig, B * B, 0.0), axis=0)
    good = rv > 1e-12
    rj_i = 1.0 - bv[good] / rv[good]
    return dict(h=h, n_entities=int(good.sum()), pairs_median=float(np.median(npair)),
                RJ_pooled=float(1.0 - bv.sum() / rv.sum()), RJ_median=float(np.median(rj_i)),
                RJ_mean=float(np.mean(rj_i)),
                big_share_pooled=float((big_up.sum() + big_dn.sum()) / rv.sum()),
                big_up_share=float(big_up.sum() / rv.sum()), big_down_share=float(big_dn.sum() / rv.sum()),
                big_share_median=float(np.median((big_up[good] + big_dn[good]) / rv[good])),
                signed_pooled=float((pos.sum() - neg.sum()) / rv.sum()),
                signed_median=float(np.median((pos[good] - neg[good]) / rv[good])))


def all_bns(X, R, fl, K, ids=None):
    es = ml.entity_setup(X, R, fl, K, ids)
    T = es["Xe"].shape[0]
    out = {}
    for h in (1, 4, 13):
        if T // h < 8:
            continue
        r = bns_stats(es, h)
        if r:
            out[str(h)] = r
    return out


class SVState(ml.HState):
    """W0 + time-varying lasting-volatility multiplier: a_i(t+1) = phi a_i(t) + sqrt(1 - phi^2) s_a eps,
    u_i^2 = exp(a_i - s_a^2 / 2) (E u^2 = 1), on core and folded jump variance alike."""

    def __init__(self, p, L0, rng, fold_lamc, s_a, rng_u, phi=PHI_SV):
        self.s_a = float(s_a)
        self.phi = float(phi)
        super().__init__(p, L0, rng, fold_lamc, 0.0, rng_u)
        self.a = self.s_a * self.rng_u.standard_normal(self.N)
        self._set_u()

    def _set_u(self):
        self.u = np.exp(0.5 * (self.a - 0.5 * self.s_a ** 2)) if self.s_a > 0 else np.ones(self.N)

    def step_lasting(self) -> None:
        if self.s_a > 0:
            self.a = self.phi * self.a + math.sqrt(1.0 - self.phi ** 2) * self.s_a * self.rng_u.standard_normal(self.N)
            self._set_u()
        ids_before = self.ids.copy()
        super().step_lasting()
        reb = self.ids != ids_before
        if reb.any() and self.s_a > 0:
            self.a[reb] = self.s_a * self.rng_u.standard_normal(int(reb.sum()))
            self._set_u()


def make_sv_world(p4w, L0, s_a):
    lamc = float(p4w.jump_lam * p4w.jump_c)
    p_fold = cr.replace(p4w, jump_lam=0.0, jump_c=0.0)

    def sim(seed):
        rng = np.random.default_rng(seed)
        st = SVState(p_fold, L0, rng, lamc, s_a, np.random.default_rng(seed + 2_000_003))
        return mp._run_state(st, sim.T)
    sim.T = None
    return sim


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n", type=int, default=5)
    ap.add_argument("--data-only", action="store_true")
    args = ap.parse_args()
    pn = args.panel
    cfg = gold.PANELS[pn]
    pre = json.loads((HERE / f"results_{pn}.json").read_text())
    t0 = time.time()

    def log(msg):
        print(f"[{pn} {time.time() - t0:7.1f}s] {msg}", flush=True)

    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    out = {"panel": pn, "label": "POST HOC (exploratory)", "data": all_bns(X, R, floors, K)}
    for h, r in out["data"].items():
        log(f"data h={h}: RJ pooled {r['RJ_pooled']:.3f} median {r['RJ_median']:.3f}; big>4sig {r['big_share_pooled']:.3f} "
            f"(up {r['big_up_share']:.3f} down {r['big_down_share']:.3f}); signed {r['signed_pooled']:+.3f}")
    path = HERE / f"bns_{pn}.json"
    path.write_text(json.dumps(_jsonable(out), indent=1))
    if args.data_only:
        return
    sbp = sb if cfg["spec_b"] else None
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)
    log("fit done")
    # SV calibration on the pre-registered target
    target = pre["calib_target"]
    cal = {}
    for s_a in SA_GRID:
        w = make_sv_world(p4w, L0, s_a)
        w.T = T
        vals = []
        for s in (500, 501):
            Xs, Rs, fls, ids = w(s)
            st = ml.all_stats(Xs, Rs, fls, K, ids=ids, full=False, p0_hs=(13, 26, 52))
            vals.append(ml.calib_target(st["P0"]))
        cal[str(s_a)] = float(np.mean(vals))
        log(f"  cal SV s_a={s_a}: {cal[str(s_a)]:.4f} (target {target:.4f})")
    sa_star, flag = _interp_cross(SA_GRID, [cal[str(s)] for s in SA_GRID], target)
    out["sv_calibration"] = dict(grid=cal, s_a_star=float(sa_star), flag=flag, phi=PHI_SV)
    log(f"SV s_a*={sa_star:.3f} ({flag})")
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=pre["calibration"]["lam_star"]),
        "W0": ml.make_world("H", p4w, a3w, L0, L0a, s_L=0.0),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=pre["calibration"]["sL_star"]),
        "P4v": mp.make_posthoc_world("P4v", p4w, L0),
        "SV": make_sv_world(p4w, L0, float(sa_star)),
    }
    out["worlds"] = {}
    for nm, w in worlds.items():
        w.T = T
        rows = []
        for s in range(args.n):
            Xs, Rs, fls, ids = w(300 + s)
            row = {"bns": all_bns(Xs, Rs, fls, K, ids)}
            if nm == "SV":
                st = ml.all_stats(Xs, Rs, fls, K, ids=ids, full=True)
                row["stats"] = {k: st[k] for k in ("P0", "S1", "S2", "S3", "S3_s") if k in st}
                row["S5"] = mp.s5_retention(Xs, Rs, fls, K, ids=ids)
            rows.append(row)
            del Xs, Rs, fls, ids
        out["worlds"][nm] = rows
        hh = "4"
        log(f"  {nm}: RJ_median(h=4) {np.nanmedian([r['bns'].get(hh, {}).get('RJ_median', np.nan) for r in rows]):.3f} "
            f"big>4sig {np.nanmedian([r['bns'].get(hh, {}).get('big_share_pooled', np.nan) for r in rows]):.3f} "
            f"signed {np.nanmedian([r['bns'].get(hh, {}).get('signed_pooled', np.nan) for r in rows]):+.3f}")
        path.write_text(json.dumps(_jsonable(out), indent=1))
    out["elapsed_sec"] = round(time.time() - t0, 1)
    path.write_text(json.dumps(_jsonable(out), indent=1))
    log("saved")


if __name__ == "__main__":
    main()
