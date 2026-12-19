#!/usr/bin/env python3
"""Exploratory (DEVELOPMENT): does P4 under-state how much passing noise differs BETWEEN entities
at the same rank?

Fork C (ml_baseline) found that P4's interval coverage falls from calm to volatile entities in
17/17 cells, and that its intervals are too wide for calm entities. volume_noise.py found that
item volume explains 2.5-4x more of the cross-entity variation in passing noise than rank does.
The model gives entities different noise only through its rank law and one lognormal amplitude
(spread s_vol). Direct moment, same code path for data and model:
  within each permanent-rank band ([1,K/64], (K/64,K/16], (K/16,K/4], (K/4,K]), the cross-entity
  SD of log(robust SD of passing deviation), the deviation being X minus its centred 13-week
  running median. Entities with >= 26 present weeks of one identity.
Data: also the same SD after removing the within-band linear effect of log median item count
(the part of the dispersion an observable explains).
Prediction (Claude Opus 5.5, 21:45 JST, before running): the data's within-band dispersion
exceeds P4's by >= 1.5x in every band on every panel. Volume removes 20-50% of the data's
dispersion (in variance), and the residual still exceeds P4's.
P4 as in Suite A Goal 1 (full-panel fit, deconvolved ladder, refined drift); 3 seeds (300-302).
"""
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "hn_prospective"))
import hn_runner as hr  # noqa: E402

cr, gold, pfh = hr.cr, hr.gold, hr.pfh


def bands_of(R, fl, K):
    Rf = np.where(np.isfinite(R), R, fl[:, None])
    order = np.argsort(Rf.mean(axis=0), kind="stable")
    band = np.full(R.shape[1], -1)
    edges = [0, K // 64, K // 16, K // 4, K]
    for b in range(4):
        band[order[edges[b]:edges[b + 1]]] = b
    return band


def ent_noise(X):
    rm = pd.DataFrame(X).rolling(13, center=True, min_periods=7).median().to_numpy()
    dev = X - rm
    n_ok = np.isfinite(dev).sum(axis=0)
    with np.errstate(all="ignore"):
        q75 = np.nanpercentile(dev, 75, axis=0)
        q25 = np.nanpercentile(dev, 25, axis=0)
    nz = (q75 - q25) / 1.349
    nz[n_ok < 26] = np.nan
    return nz


def id_mask(X, ids):
    Xm = X.copy()
    for j in range(X.shape[1]):
        v, c = np.unique(ids[:, j], return_counts=True)
        Xm[ids[:, j] != v[np.argmax(c)], j] = np.nan
    return Xm


def disp(nz, band, items=None):
    out = []
    for b in range(4):
        m = (band == b) & np.isfinite(nz) & (nz > 0)
        if items is not None:
            m &= np.isfinite(items) & (items > 0)
        ln = np.log(nz[m])
        r = dict(n=int(m.sum()), sd_log_noise=float(np.std(ln)), median_noise=float(np.exp(np.median(ln))),
                 q10=float(np.exp(np.quantile(ln, 0.1))), q90=float(np.exp(np.quantile(ln, 0.9))))
        if items is not None and m.sum() > 10:
            li = np.log(items[m])
            bfit = np.polyfit(li, ln, 1)
            r["sd_log_noise_net_of_volume"] = float(np.std(ln - np.polyval(bfit, li)))
            r["volume_slope"] = float(bfit[0])
        out.append(r)
    return out


def run(pn):
    cfg = gold.PANELS[pn]
    data, sb = gold.load_cached(pn)
    X, R, C = data["X"].astype(float), data["R"].astype(float), data["C"].astype(float)
    fl = data["floors"].astype(float)
    K = int(data["K"])
    T = X.shape[0]
    t0 = time.time()
    full_arms = list(pfh.ARMS)
    pfh.ARMS = [a for a in full_arms if a[0] in ("M0_R6", "P4_m3_9sc")]
    p = pfh.fit_all_arms(X, R, K, floors=fl, spec_b=sb if cfg.get("spec_b") else None)["P4_m3_9sc"]
    pfh.ARMS = full_arms
    block, pres = cfg["block"], cfg["pres"]
    nb = T // block
    start = T - nb * block
    m0 = gold.wmean(X, start, start + block, min(pres, 0.75))
    with np.errstate(all="ignore"):
        ma = np.nanmean(X, axis=0)
    m0 = np.where(np.isfinite(m0), m0, np.where(np.isfinite(ma), ma, float(np.nanmin(ma))))
    L0 = cr.deconvolve_starting_ladder(p, m0, block=block, iters=5)
    dz, dg, _ = cr._refine_drift_smooth(p, L0)
    p = cr.replace(p, drift_z=dz, drift_g=dg)
    band = bands_of(R, fl, K)
    items = np.nanmedian(np.where(np.isfinite(X), C, np.nan), axis=0)
    d_data = disp(ent_noise(X), band, items)
    sims = []
    for sd in range(3):
        Xs, Rs, ids = cr.simulate_common_panel(p, L0, T_sim=T, seed=300 + sd, apply_absence=True)
        Xs, Rs = Xs.astype(float), Rs.astype(float)
        fl_s = np.sum(np.isfinite(Rs), axis=1).astype(float) + 1.0
        sims.append(disp(ent_noise(id_mask(Xs, ids)), bands_of(Rs, fl_s, K)))
    d_p4 = [dict(sd_log_noise=float(np.median([s[b]["sd_log_noise"] for s in sims])),
                 median_noise=float(np.median([s[b]["median_noise"] for s in sims]))) for b in range(4)]
    res = dict(panel=pn, K=K, s_vol=float(p.s_vol), fit_and_sim_sec=round(time.time() - t0, 1), data=d_data, p4=d_p4)
    print(f"{pn:24s} s_vol={p.s_vol:.3f} | within-band SD of log noise, data / net-of-volume / P4: " +
          "; ".join(f"b{b}: {d_data[b]['sd_log_noise']:.3f}/{d_data[b].get('sd_log_noise_net_of_volume', float('nan')):.3f}/{d_p4[b]['sd_log_noise']:.3f}"
                    for b in range(4)) +
          " | median noise data/P4: " + "; ".join(f"{d_data[b]['median_noise']:.3f}/{d_p4[b]['median_noise']:.3f}" for b in range(4)),
          flush=True)
    return res


out = {}
for pn in sys.argv[1:] or ["facebook_a", "reddit_submissions_long", "reddit_comments_ext"]:
    out[pn] = run(pn)
    (HERE / "noise_dispersion_results.json").write_text(json.dumps(out, indent=1))
