#!/usr/bin/env python3
"""POST HOC (exploratory; not in PREDICTIONS.md): do an outlet's large lasting moves CLUSTER in time?

Rivals for the within-outlet heavy tail (S1): iid rare jumps (P4, J*) give no time clustering of movement
size; static between-outlet heterogeneity (H*, Hc, P4v) gives a FLAT positive correlation of movement size
at every separation; time-varying lasting volatility (SV) gives a correlation that DECAYS with separation.

Statistic (per horizon h): non-overlapping band-week-demeaned h-increments on a grid; within each window and
permanent-rank band, |increment| -> rank-normal score z (removes band and calendar scale); rho(k) = pooled
correlation of z_{i,t} and z_{i,t+k} over outlets.  near = the first lag with no shared endpoint and a gap
of >= 12 weeks; far = lags with a gap >= 39 weeks.  C = rho(near) - mean rho(far) (clustering);
F = mean rho(far) (the static, persistent part).  Data: outlet bootstrap (200).  Worlds: 3 seeds (300..302).

usage: python -u clustering.py <panel> [--n 3]
"""
from __future__ import annotations

import argparse
import json
import time
import warnings
from pathlib import Path

import numpy as np
from scipy.special import ndtri

warnings.simplefilter("ignore")
import mech_lib as ml  # noqa: E402
import mech_posthoc as mp  # noqa: E402
import bns_posthoc as bp  # noqa: E402

gold = ml.gold
HERE = Path(__file__).resolve().parent


def zscores(es, h, offset=0):
    dm, _ = ml.demeaned_increments(es, h)
    G = np.abs(dm[offset::h])
    bands = es["bands"]
    Z = np.full_like(G, np.nan)
    for t in range(G.shape[0]):
        for b in np.unique(bands):
            sel = np.where(bands == b)[0]
            v = G[t, sel]
            ok = np.isfinite(v)
            n = int(ok.sum())
            if n < 10:
                continue
            r = np.empty(n)
            r[np.argsort(v[ok], kind="stable")] = np.arange(1, n + 1)
            Z[t, sel[ok]] = ndtri((r - 0.5) / n)
    return Z


def rho_profile(Z, kmax, cols=None):
    if cols is not None:
        Z = Z[:, cols]
    out = {}
    for k in range(1, min(kmax, Z.shape[0] - 1) + 1):
        a, b = Z[:-k].ravel(), Z[k:].ravel()
        ok = np.isfinite(a) & np.isfinite(b)
        if ok.sum() >= 200:
            out[k] = float(np.corrcoef(a[ok], b[ok])[0, 1])
    return out


def summarize(prof, h):
    near = [k for k in prof if (k - 1) * h >= 12]
    near = min(near) if near else None
    far = [k for k in prof if (k - 1) * h >= 39]
    if near is None or not far:
        return dict(near=near, far=far, C=np.nan, F=np.nan, rho_near=np.nan)
    F = float(np.mean([prof[k] for k in far]))
    return dict(near=near, far=far, rho_near=prof[near], F=F, C=prof[near] - F)


def stats(X, R, fl, K, ids=None, hs=(4, 13), boot=0, seed=0):
    es = ml.entity_setup(X, R, fl, K, ids)
    T = es["T"]
    res = {}
    for h in hs:
        if (T - h) // h < 6:
            continue
        Z = zscores(es, h)
        prof = rho_profile(Z, kmax=20 if h == 4 else 8)
        s = summarize(prof, h)
        s["profile"] = prof
        if boot:
            rng = np.random.default_rng(seed)
            N = Z.shape[1]
            Cs, Fs = [], []
            for _ in range(boot):
                cols = rng.integers(0, N, N)
                sb = summarize(rho_profile(Z, kmax=max(prof) if prof else 1, cols=cols), h)
                Cs.append(sb["C"]); Fs.append(sb["F"])
            s["C_boot90"] = [float(np.nanpercentile(Cs, 5)), float(np.nanpercentile(Cs, 95))]
            s["F_boot90"] = [float(np.nanpercentile(Fs, 5)), float(np.nanpercentile(Fs, 95))]
        res[str(h)] = s
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n", type=int, default=3)
    args = ap.parse_args()
    pn = args.panel
    cfg = gold.PANELS[pn]
    pre = json.loads((HERE / f"results_{pn}.json").read_text())
    s_a = json.loads((HERE / f"bns_{pn}.json").read_text())["sv_calibration"]["s_a_star"]
    t0 = time.time()

    def log(msg):
        print(f"[{pn} {time.time() - t0:7.1f}s] {msg}", flush=True)

    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    sbp = sb if cfg["spec_b"] else None
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)
    out = {"panel": pn, "label": "POST HOC (exploratory)", "T": T, "data": stats(X, R, floors, K, boot=200), "worlds": {}}
    for h, s in out["data"].items():
        log(f"data h={h}: rho(near={s['near']})={s['rho_near']:.3f} F={s['F']:.3f} C={s['C']:.3f} "
            f"C90={np.round(s.get('C_boot90', [np.nan] * 2), 3)} profile={ {k: round(v, 3) for k, v in s['profile'].items()} }")
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=pre["calibration"]["lam_star"]),
        "W0": ml.make_world("H", p4w, a3w, L0, L0a, s_L=0.0),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=pre["calibration"]["sL_star"]),
        "Hc": mp.make_posthoc_world("Hc", p4w, L0),
        "P4v": mp.make_posthoc_world("P4v", p4w, L0),
        "SV": bp.make_sv_world(p4w, L0, s_a),
    }
    for nm, w in worlds.items():
        w.T = T
        rows = []
        for s in range(args.n):
            Xs, Rs, fls, ids = w(300 + s)
            rows.append(stats(Xs, Rs, fls, K, ids))
            del Xs, Rs, fls, ids
        out["worlds"][nm] = rows
        for h in rows[0]:
            C = [r[h]["C"] for r in rows if h in r]; F = [r[h]["F"] for r in rows if h in r]
            log(f"  {nm} h={h}: C={np.round(C, 3)} F={np.round(F, 3)}")
        (HERE / f"clustering_{pn}.json").write_text(json.dumps(out, indent=1, default=float))
    out["elapsed_sec"] = round(time.time() - t0, 1)
    (HERE / f"clustering_{pn}.json").write_text(json.dumps(out, indent=1, default=float))
    log("saved")


if __name__ == "__main__":
    main()
