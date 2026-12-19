#!/usr/bin/env python3
"""POST HOC (exploratory; not in PREDICTIONS.md).

(1) Were the BIG year-scale moves sudden?  Finding 1 calls them "rare oversized lasting moves".  For every
outlet and start week t (stride 4), take the band-week-demeaned level path over H weeks (H = 52; Instagram* 24),
cut into 4-week steps; D = total change.  Big = top 5% of |D| within the permanent-rank band.  Sudden share
s = largest single 4-week step in the direction of D, divided by |D| (1 = all of the year's change came in one
4-week step; a smooth run of 13 steps gives about 1/13 plus noise).  Reported on weekly levels and on the
centered 5-week running median (removes one- and two-week spikes).  Worlds: 3 seeds (300..302).

(2) Identification on the SV world: does estimate_common (meta) read slowly varying lasting volatility as
jumps?  5 seeds (700..704), as in run_panel.py's check.

usage: python -u lumpy_year.py <panel> [--n 3] [--n_id 5] [--skip_ident]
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
import mech_posthoc as mp  # noqa: E402
import bns_posthoc as bp  # noqa: E402
import shape_posthoc as sp  # noqa: E402

cr, gold = ml.cr, ml.gold
HERE = Path(__file__).resolve().parent


def sudden_stats(X, R, fl, K, ids=None, H=52, step=4, top=0.05, stride=4):
    es = ml.entity_setup(X, R, fl, K, ids)
    Y = sp.band_week_demean_levels(es)
    T = Y.shape[0]
    nst = H // step
    idm = es["ids"]
    out = {}
    for nm, A in (("raw", Y), ("median5", sp.running_median(Y, 5))):
        Ds, Ss, Bs = [], [], []
        for t in range(2, T - nst * step - 2, stride):
            idx = t + step * np.arange(nst + 1)
            P = A[idx]
            ok = np.all(np.isfinite(P), axis=0)
            if idm is not None:
                ok &= np.all(idm[t:idx[-1] + 1] == idm[t][None, :], axis=0)
            if ok.sum() < 5:
                continue
            d = np.diff(P[:, ok], axis=0)
            D = P[-1, ok] - P[0, ok]
            nz = np.abs(D) > 0
            s = np.full(D.size, np.nan)
            s[nz] = np.max(d[:, nz] * np.sign(D[nz])[None, :], axis=0) / np.abs(D[nz])
            Ds.append(D); Ss.append(s); Bs.append(es["bands"][ok])
        if not Ds:
            continue
        D, S, B = np.concatenate(Ds), np.concatenate(Ss), np.concatenate(Bs)
        big = np.zeros(D.size, bool)
        for b in np.unique(B):
            sel = B == b
            if sel.sum() < 100:
                continue
            big[sel] = np.abs(D[sel]) >= np.quantile(np.abs(D[sel]), 1.0 - top)
        r = {"all_median": float(np.nanmedian(S)), "all_frac_ge_half": float(np.nanmean(S >= 0.5))}
        for sg, m in (("rises", big & (D > 0)), ("falls", big & (D < 0))):
            r[sg] = dict(n=int(m.sum()), median=float(np.nanmedian(S[m])) if m.any() else np.nan,
                         frac_ge_half=float(np.nanmean(S[m] >= 0.5)) if m.any() else np.nan,
                         p90=float(np.nanpercentile(S[m], 90)) if m.any() else np.nan)
        out[nm] = r
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n", type=int, default=3)
    ap.add_argument("--n_id", type=int, default=5)
    ap.add_argument("--skip_ident", action="store_true")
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
    H = 52 if T > 80 else 24
    sbp = sb if cfg["spec_b"] else None
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)
    out_path = HERE / f"lumpy_year_{pn}.json"
    out = {"panel": pn, "label": "POST HOC (exploratory)", "H": H, "data": sudden_stats(X, R, floors, K, H=H), "worlds": {}}

    def fmt(r):
        return " ".join(f"{k}: rises {v['rises']['median']:.2f} ({v['rises']['frac_ge_half']:.2f}) falls {v['falls']['median']:.2f} "
                        f"({v['falls']['frac_ge_half']:.2f}) all {v['all_median']:.2f};" for k, v in r.items())
    log("data " + fmt(out["data"]))
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=pre["calibration"]["lam_star"]),
        "W0": ml.make_world("H", p4w, a3w, L0, L0a, s_L=0.0),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=pre["calibration"]["sL_star"]),
        "P4v": mp.make_posthoc_world("P4v", p4w, L0),
        "SV": bp.make_sv_world(p4w, L0, s_a),
    }
    for nm, w in worlds.items():
        w.T = T
        rows = []
        for s in range(args.n):
            Xs, Rs, fls, ids = w(300 + s)
            rows.append(sudden_stats(Xs, Rs, fls, K, ids, H=H))
            del Xs, Rs, fls, ids
        out["worlds"][nm] = rows
        for r in rows:
            log(f"  {nm} " + fmt(r))
        out_path.write_text(json.dumps(out, indent=1, default=float))
    if not args.skip_ident:
        w = worlds["SV"]
        rows = []
        for s in range(args.n_id):
            Xs, Rs, fls, ids = w(700 + s)
            pe = cr.estimate_common(Xs, Rs, K=K, floors=fls, spec_b=sbp, refine_drift=False,
                                    innov_mode="empirical", asymmetry=False, scale_moment="meta")
            j = (pe.diag or {}).get("jumps", {})
            rows.append(dict(seed=700 + s, active=bool(j.get("active", False)),
                             gap_share=float(j.get("gap_share", float("nan"))),
                             lam_c=float(j.get("lam_c", float("nan")))))
            del Xs, Rs, ids
        out["ident_SV"] = rows
        log(f"  ident SV: gap_share median={np.median([r['gap_share'] for r in rows]):.3f} "
            f"[{min(r['gap_share'] for r in rows):.3f}, {max(r['gap_share'] for r in rows):.3f}] "
            f"active {sum(r['active'] for r in rows)}/{len(rows)}")
    out["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(out, indent=1, default=float))
    log("saved")


if __name__ == "__main__":
    main()
