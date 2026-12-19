#!/usr/bin/env python3
"""Exploratory (DEVELOPMENT): how much of 'temperament' (Finding 5, the D1 ratio) is item volume?

Finding 5 measures temperament as follows. Within permanent-rank bands (0,K/16), (K/16,K/4),
(K/4,K), sort entities into thirds by first-half median |weekly change|. Then take the ratio of
second-half 1-week variance, volatile third over quiet third. Cross-fitted over both halves;
averaged over the 6 band-half cells. Code is astra_v2/diag_lasting.py, used verbatim through
hn_runner.temperament / estimate.

Three sortings, same cells, same second-half statistic:
  (a) VOLATILITY: the recorded statistic (should reproduce the recorded D1, e.g. Reddit
      Submissions 2.85);
  (b) VOLUME: thirds by first-half median weekly item count. The low-volume third takes the
      'volatile' slot. This uses an observable, so it does not select on noise;
  (c) VOLATILITY NET OF VOLUME: thirds by the residual of log first-half volatility on log
      first-half volume, fitted within band.
Prediction (written before running, Claude Opus 5.5, 21:50 JST): (b) gives a ratio well above 1
on every panel (1.4-2.0). (c) stays above 1.3 but well below (a), meaning volume explains part
but not all of temperament.
"""
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
HNP = HERE.parent / "hn_prospective"
sys.path.insert(0, str(HNP))
import hn_runner as hr  # noqa: E402  (frozen common_rankdiff fdaf0be + the verbatim D1 estimate)

CACHE = Path("/Users/hindman/.gemini/antigravity/brain/ce72fa6c-1e11-45f7-b5a4-535d19417227/scratch/panel_cache")
HN = HERE.parents[3] / "data/raw/hn_derived_2018-12_2022-12/hn_panel_full.npz"


def load(pn):
    z = dict(np.load(HN if pn == "hacker_news_domains" else CACHE / f"{pn}.npz", allow_pickle=True))
    return z["X"].astype(float), z["R"].astype(float), z["C"].astype(float), z["floors"].astype(float), int(z["K"])


def d1(X, R, C, fl, K, phi, mode):
    idx = np.argsort(np.where(np.isfinite(R), R, fl[:, None]).mean(axis=0), kind="stable")[:K]
    ctr = hr.cr._top_k_center(X, R, K)
    x = (X - ctr)[:, idx]
    c = np.where(np.isfinite(X), C, np.nan)[:, idx]
    half = len(x) // 2
    out = []
    with np.errstate(all="ignore"):
        for (tr, te, ctr_) in [(x[:half], x[half:], c[:half]), (x[half:], x[:half], c[half:])]:
            diff = np.diff(tr, axis=0)
            diff -= np.nanmean(diff, axis=1, keepdims=True)
            vol = np.nanmedian(np.abs(diff), axis=0)
            itm = np.nanmedian(ctr_, axis=0)
            for lo, hi in [(0, K // 16), (K // 16, K // 4), (K // 4, K)]:
                ok = ((np.arange(K) >= lo) & (np.arange(K) < hi) & (np.isfinite(tr).mean(axis=0) >= .5)
                      & (np.isfinite(te).mean(axis=0) >= .5) & np.isfinite(vol) & (vol > 0) & np.isfinite(itm) & (itm > 0))
                ids = np.flatnonzero(ok)
                if mode == "volatility":
                    score = vol[ids]
                elif mode == "volume":
                    score = -np.log(itm[ids])  # low volume -> high score -> 'volatile' third
                elif mode == "volatility_net_of_volume":
                    lv, li = np.log(vol[ids]), np.log(itm[ids])
                    b = np.polyfit(li, lv, 1)
                    score = lv - np.polyval(b, li)
                else:
                    raise ValueError(mode)
                qs = np.array_split(ids[np.argsort(score, kind="stable")], 3)
                out.append([hr.estimate(te[:, i], phi) for i in qs])
    m = np.array(out)
    ratio = m[:, 2].mean(axis=0) / m[:, 0].mean(axis=0)
    return dict(q_ratio=float(ratio[0]), D1_ratio=float(ratio[1]), n_cells=int(m.shape[0]))


PHI = {"facebook_a": None, "reddit_submissions_long": None, "reddit_comments_ext": None, "hacker_news_domains": 0.35}
g1 = json.loads((HERE.parents[1] / "2026-11-25_common_model/round10_council/parsimony_g1_results.json").read_text())
for pn in PHI:
    if PHI[pn] is None:
        try:
            PHI[pn] = float(g1["panels"][pn]["arms"]["P4_m3_9sc"]["params"]["phi"])
        except Exception:
            PHI[pn] = 0.84
res = {}
for pn in sys.argv[1:] or list(PHI):
    X, R, C, fl, K = load(pn)
    r = {m: d1(X, R, C, fl, K, PHI[pn], m) for m in ("volatility", "volume", "volatility_net_of_volume")}
    r["phi"] = PHI[pn]
    res[pn] = r
    print(f"{pn:26s} phi={PHI[pn]:.3f} | D1: volatility {r['volatility']['D1_ratio']:.3f} | volume {r['volume']['D1_ratio']:.3f} | "
          f"net-of-volume {r['volatility_net_of_volume']['D1_ratio']:.3f} || lasting q: {r['volatility']['q_ratio']:.3f} / "
          f"{r['volume']['q_ratio']:.3f} / {r['volatility_net_of_volume']['q_ratio']:.3f}", flush=True)
(HERE / "temperament_by_volume_results.json").write_text(json.dumps(res, indent=1))
