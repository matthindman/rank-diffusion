#!/usr/bin/env python3
"""POST HOC (exploratory; not in PREDICTIONS.md): is "big rises last, big falls recover" a product of
selecting the universe on permanent rank over the WHOLE panel (look-ahead: an outlet near the inclusion
boundary is in the universe only if its falls were made up)?

Design: moves start at t >= t0 (stride 4, overlapping windows), retention slope of the change t -> t+h+L on
the change t -> t+h (h = 13), own-scale z from post-t0 increments, big = |z| > 3, 'mid' = middle 80%.
  FULL : universe from the whole panel (as everywhere else in this folder);
  PRE  : universe from weeks [0, t0) only (absence-penalized permanent rank and presence >= 0.5 there), so
         membership cannot depend on what happens after the move.
Absent weeks stay missing (as everywhere in this folder); 'miss' = share of big moves (both endpoints of the
h-move observed) whose end point t+h+L is missing, i.e. the outlet is absent a year on (survivorship).
Worlds: P4, Jstar, Hstar, SV; 3 seeds (300..302).

usage: python -u selection_check.py <panel> [--n 3]
"""
from __future__ import annotations

import argparse
import json
import time
import warnings
from pathlib import Path

import numpy as np

warnings.simplefilter("ignore")
import mech_lib as ml  # noqa: E402
import bns_posthoc as bp  # noqa: E402

cr, gold = ml.cr, ml.gold
HERE = Path(__file__).resolve().parent


def setup(X, R, floors, K, ids, t0, pre):
    X = np.asarray(X, float); R = np.asarray(R, float); floors = np.asarray(floors, float)
    T, N = X.shape
    pen = np.where(np.isfinite(R), R, floors[:, None])
    sl = slice(0, t0) if pre else slice(0, T)
    rperm = pen[sl].mean(axis=0)
    pres = np.isfinite(R[sl]).mean(axis=0)
    pr_ord = np.empty(N)
    pr_ord[np.argsort(rperm, kind="stable")] = np.arange(1, N + 1)
    edges = cr._band_edges(K, N)
    nb = len(edges) - 1
    band_all = np.clip(np.searchsorted(edges, pr_ord, side="right") - 1, 0, nb - 1)
    band_of = np.where(pres >= 0.5, band_all, -1)
    Xc = X - cr._top_k_center(X, R, K)
    Xc[:t0] = np.nan
    idx = np.flatnonzero((band_of >= 0) & (band_of < nb - 1))
    ide = None if ids is None else np.asarray(ids)[:, idx]
    return dict(Xe=Xc[:, idx], bands=band_of[idx], pr=pr_ord[idx], N=N, T=T, ids=ide)


def _slope(d, D, m, nmin=15):
    if m.sum() < nmin:
        return float("nan")
    return float(np.sum(d[m] * D[m]) / np.sum(d[m] * d[m]))


def ret_post(es, t0, h=13, L=52, stride=4, zcut=3.0):
    T = es["T"]
    dm, _ = ml.demeaned_increments(es, h)
    dL, _ = ml.demeaned_increments(es, h + L)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sc = np.nanmedian(np.abs(dm[t0:]), axis=0) / ml.MAD_SD
        cnt = np.isfinite(dm[t0:]).sum(axis=0)
    sc[(cnt < 8) | ~(sc > 1e-8)] = np.nan
    ds, Ds, zs, ms = [], [], [], []
    for t in range(t0, T - h - L, stride):
        okm = np.isfinite(dm[t])
        ok = okm & np.isfinite(dL[t])
        ds.append(dm[t][ok]); Ds.append(dL[t][ok]); zs.append((dm[t] / sc)[ok])
        # survivorship: big moves whose end point a year on is missing
        zm = dm[t][okm] / sc[okm]
        ms.append((np.abs(zm[np.isfinite(zm)]) > zcut, ~np.isfinite(dL[t][okm][np.isfinite(zm)]), np.sign(zm[np.isfinite(zm)])))
    if not ds:
        return None
    d, D, z = (np.concatenate(a) for a in (ds, Ds, zs))
    bigm = np.concatenate([m[0] for m in ms]); miss = np.concatenate([m[1] for m in ms]); sg = np.concatenate([m[2] for m in ms])
    if d.size < 200:
        return None
    q10, q90 = np.quantile(d, [0.10, 0.90])
    fz = np.isfinite(z)
    up, dn = fz & (z > zcut), fz & (z < -zcut)
    return dict(n=int(d.size), z_up=_slope(d, D, up), z_down=_slope(d, D, dn), n_up=int(up.sum()), n_down=int(dn.sum()),
                mid=_slope(d, D, (d > q10) & (d < q90)),
                miss_up=float(miss[bigm & (sg > 0)].mean()) if (bigm & (sg > 0)).any() else float("nan"),
                miss_down=float(miss[bigm & (sg < 0)].mean()) if (bigm & (sg < 0)).any() else float("nan"))


def both(X, R, fl, K, ids, t0, L):
    return {nm: ret_post(setup(X, R, fl, K, ids, t0, pre), t0, L=L) for nm, pre in (("FULL", False), ("PRE", True))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n", type=int, default=3)
    args = ap.parse_args()
    pn = args.panel
    cfg = gold.PANELS[pn]
    pre = json.loads((HERE / f"results_{pn}.json").read_text())
    s_a = json.loads((HERE / f"bns_{pn}.json").read_text())["sv_calibration"]["s_a_star"]
    t0c = time.time()

    def log(msg):
        print(f"[{pn} {time.time() - t0c:7.1f}s] {msg}", flush=True)

    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    t0, L = (60, 52) if T > 150 else ((26, 26) if T > 80 else (13, 13))
    sbp = sb if cfg["spec_b"] else None
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)

    def fmt(r):
        return " | ".join(f"{k}: up {v['z_up']:.3f} (n {v['n_up']}, miss {v['miss_up']:.3f}) down {v['z_down']:.3f} "
                          f"(n {v['n_down']}, miss {v['miss_down']:.3f}) mid {v['mid']:.3f}" for k, v in r.items() if v)
    out = {"panel": pn, "label": "POST HOC (exploratory)", "t0": t0, "h": 13, "L": L, "data": both(X, R, floors, K, None, t0, L), "worlds": {}}
    log(f"t0={t0} L={L} data " + fmt(out["data"]))
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=pre["calibration"]["lam_star"]),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=pre["calibration"]["sL_star"]),
        "SV": bp.make_sv_world(p4w, L0, s_a),
    }
    for nm, w in worlds.items():
        w.T = T
        rows = []
        for s in range(args.n):
            Xs, Rs, fls, ids = w(300 + s)
            rows.append(both(Xs, Rs, fls, K, ids, t0, L))
            log(f"  {nm} seed {300 + s}: " + fmt(rows[-1]))
            del Xs, Rs, fls, ids
        out["worlds"][nm] = rows
        (HERE / f"selection_{pn}.json").write_text(json.dumps(out, indent=1, default=float))
    log("saved")


if __name__ == "__main__":
    main()
