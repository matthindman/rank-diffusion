#!/usr/bin/env python3
"""POST HOC: entity-bootstrap intervals for the S5 retention slopes on data (h = 13, |z| > 3, L = 26 and 52;
Instagram L = 13), using the same construction as mech_posthoc.s5_retention."""
from __future__ import annotations

import json
import warnings

import numpy as np

import mech_lib as ml

warnings.simplefilter("ignore")


def s5_pairs(X, R, floors, K, h=13, L=52, zcut=3.0, min_vals=8):
    es = ml.entity_setup(X, R, floors, K)
    dm, _ = ml.demeaned_increments(es, h)
    dL, _ = ml.demeaned_increments(es, h + L)
    Th = dm.shape[0]
    absd = np.abs(dm)
    rows = np.arange(Th)
    ds, Ds, zs, es_ = [], [], [], []
    for t in range(0, Th, h):
        m = np.abs(rows - t) >= h
        if m.sum() < min_vals or t >= dL.shape[0]:
            continue
        sub = absd[m]
        cnt = np.isfinite(sub).sum(axis=0)
        scale = np.nanmedian(sub, axis=0) / ml.MAD_SD
        z = dm[t] / scale
        ok = (cnt >= min_vals) & np.isfinite(scale) & (scale > 1e-8) & np.isfinite(z) & np.isfinite(dL[t])
        ds.append(dm[t][ok]); Ds.append(dL[t][ok]); zs.append(z[ok]); es_.append(np.flatnonzero(ok))
    return np.concatenate(ds), np.concatenate(Ds), np.concatenate(zs), np.concatenate(es_), es["Xe"].shape[1]


def slopes(d, D, z, w, zcut=3.0):
    big = np.abs(z) > zcut
    up, dn = big & (d > 0), big & (d < 0)
    f = lambda m: float(np.sum(w[m] * d[m] * D[m]) / np.sum(w[m] * d[m] * d[m]))
    allm = np.ones_like(big)
    return dict(all=f(allm), big=f(big), up=f(up), down=f(dn), up_minus_down=f(up) - f(dn),
                n_up=float(np.sum(w[up])), n_down=float(np.sum(w[dn])))


out = {}
for pn in ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]:
    data, sb = ml.gold.load_cached(pn)
    X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
    for L in ((13, 26) if X.shape[0] < 80 else (26, 52)):
        d, D, z, ent, n_e = s5_pairs(X, R, fl, K, L=L)
        pt = slopes(d, D, z, np.ones_like(d))
        rng = np.random.default_rng(777)
        draws = {k: [] for k in pt}
        for b in range(300):
            wE = rng.multinomial(n_e, np.full(n_e, 1.0 / n_e))
            s = slopes(d, D, z, wE[ent].astype(float))
            for k in s:
                draws[k].append(s[k])
        ci = {k: [float(np.percentile(v, 5)), float(np.percentile(v, 95))] for k, v in draws.items()}
        out[f"{pn}|L{L}"] = dict(point=pt, ci90=ci)
        print(pn, f"L={L}", {k: round(v, 3) for k, v in pt.items()}, "| up-down 90%:", [round(x, 3) for x in ci["up_minus_down"]],
              "up:", [round(x, 3) for x in ci["up"]], "down:", [round(x, 3) for x in ci["down"]], flush=True)
open("s5_boot_data.json", "w").write(json.dumps(out, indent=1))
