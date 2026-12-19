#!/usr/bin/env python3
"""POST HOC: retention of FRESH big moves (the previous non-overlapping 13-week increment was not a big move
in the opposite direction, |z_prev| < 2 or same sign), so that recoveries from dips and ends of spikes
do not drive the rise/fall asymmetry. Data on all panels and one P4 world seed for reference."""
import warnings
import numpy as np
import mech_lib as ml

warnings.simplefilter("ignore")


def fresh_ret(X, R, fl, K, ids=None, h=13, L=52, zc=3.0, min_vals=8):
    es = ml.entity_setup(X, R, fl, K, ids)
    dm, _ = ml.demeaned_increments(es, h)
    dL, _ = ml.demeaned_increments(es, h + L)
    Th = dm.shape[0]
    absd = np.abs(dm)
    rows = np.arange(Th)
    Z = {}
    for t in range(0, Th, h):
        m = np.abs(rows - t) >= h
        if m.sum() < min_vals:
            continue
        sub = absd[m]
        cnt = np.isfinite(sub).sum(axis=0)
        sc = np.nanmedian(sub, axis=0) / ml.MAD_SD
        z = dm[t] / sc
        z[~((cnt >= min_vals) & np.isfinite(sc) & (sc > 1e-8))] = np.nan
        Z[t] = z
    out = {}
    for kind in ("all", "fresh"):
        acc = {"up": [[], []], "down": [[], []]}
        for t, z in Z.items():
            if t >= dL.shape[0]:
                continue
            zp = Z.get(t - h)
            ok = np.isfinite(z) & np.isfinite(dm[t]) & np.isfinite(dL[t])
            for k, sgn in (("up", 1), ("down", -1)):
                sel = ok & (sgn * z > zc)
                if kind == "fresh":
                    if zp is None:
                        continue
                    prev_opp = np.isfinite(zp) & (-sgn * zp > 2.0)
                    sel = sel & np.isfinite(zp) & ~prev_opp
                acc[k][0].append(dm[t][sel]); acc[k][1].append(dL[t][sel])
        for k in ("up", "down"):
            if not acc[k][0]:
                out[f"{kind}_{k}"] = (float("nan"), 0)
                continue
            d = np.concatenate(acc[k][0]); D = np.concatenate(acc[k][1])
            out[f"{kind}_{k}"] = (float(np.sum(d * D) / np.sum(d * d)) if d.size >= 15 else float("nan"), int(d.size))
    return out


for pn in ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]:
    data, sb = ml.gold.load_cached(pn)
    X, R, fl, K = data["X"], data["R"], data["floors"], int(data["K"])
    L = 13 if X.shape[0] < 60 else (26 if X.shape[0] < 80 else 52)
    o = fresh_ret(X, R, fl, K, L=L)
    print(pn, f"L={L}", {k: (round(v[0], 3), v[1]) for k, v in o.items()}, flush=True)
