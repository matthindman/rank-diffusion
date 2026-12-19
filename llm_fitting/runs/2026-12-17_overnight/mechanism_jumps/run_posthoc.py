#!/usr/bin/env python3
"""POST HOC Goal 2 runner (exploratory; see mech_posthoc.py). Reads the pre-registered
results_<panel>.json for the calibrated worlds and writes posthoc_<panel>.json.

usage: python -u run_posthoc.py <panel> [--n-eval 20] [--n-cal 4] [--n-id 5]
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
from run_panel import _jsonable, _interp_cross, H_GRID, J_GRID  # noqa: E402

cr, gold = ml.cr, ml.gold
HERE = Path(__file__).resolve().parent
J_EXT = [0.000625, 0.0003125, 0.00015625]
H_EXT = [3.5, 4.0, 5.0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n-eval", type=int, default=20)
    ap.add_argument("--n-cal", type=int, default=4)
    ap.add_argument("--n-id", type=int, default=5)
    args = ap.parse_args()
    pn = args.panel
    cfg = gold.PANELS[pn]
    pre = json.loads((HERE / f"results_{pn}.json").read_text())
    out_path = HERE / f"posthoc_{pn}.json"
    t0 = time.time()

    def log(msg):
        print(f"[{pn} {time.time() - t0:7.1f}s] {msg}", flush=True)

    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    sbp = sb if cfg["spec_b"] else None
    res = {"panel": pn, "label": "POST HOC (exploratory)", "args": vars(args)}
    res["data_S4"] = mp.s4_stats(X, R, floors, K)
    res["data_S5"] = mp.s5_retention(X, R, floors, K)
    target = pre["calib_target"]
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)
    log(f"fit done; data S4 {res['data_S4']}; data S5 {res['data_S5']}")

    def run_world(w, seed, full=True):
        w.T = T
        Xs, Rs, fls, ids = w(seed)
        st = ml.all_stats(Xs, Rs, fls, K, ids=ids, full=full, p0_hs=ml.P0_HS if full else (13, 26, 52))
        if full:
            st["S4"] = mp.s4_stats(Xs, Rs, fls, K, ids=ids)
            st["S5"] = mp.s5_retention(Xs, Rs, fls, K, ids=ids)
        return st, (Xs, Rs, fls, ids)

    # 1. extended calibration grids
    cal = {"J_ext": {}, "H_ext": {}}
    seeds = [500 + i for i in range(args.n_cal)]
    for lam in J_EXT:
        w = ml.make_world("J", p4w, a3w, L0, L0a, lam=lam)
        cal["J_ext"][str(lam)] = float(np.mean([ml.calib_target(run_world(w, s, full=False)[0]["P0"]) for s in seeds]))
        log(f"  cal J lam={lam:.6f}: {cal['J_ext'][str(lam)]:.4f} (target {target:.4f})")
    for sL in H_EXT:
        w = ml.make_world("H", p4w, a3w, L0, L0a, s_L=sL)
        cal["H_ext"][str(sL)] = float(np.mean([ml.calib_target(run_world(w, s, full=False)[0]["P0"]) for s in seeds]))
        log(f"  cal H s_L={sL:.2f}: {cal['H_ext'][str(sL)]:.4f} (target {target:.4f})")
    jx = J_GRID + J_EXT
    jf = [pre["calibration"]["J"][str(l)] for l in J_GRID] + [cal["J_ext"][str(l)] for l in J_EXT]
    hx = H_GRID + H_EXT
    hf = [pre["calibration"]["H"][str(s)] for s in H_GRID] + [cal["H_ext"][str(s)] for s in H_EXT]
    ll, fJ = _interp_cross([math.log(l) for l in jx], jf, target)
    sl, fH = _interp_cross(hx, hf, target)
    cal.update(lam_2star=float(math.exp(ll)), J2_flag=fJ, sL_2star=float(sl), H2_flag=fH)
    res["calibration_ext"] = cal
    log(f"extended calibration: lambda**={math.exp(ll):.6f} ({fJ}); s_L**={sl:.3f} ({fH})")

    # 2. worlds: S4 for the pre-registered worlds (same seeds -> same panels), full stats for new worlds
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=pre["calibration"]["lam_star"]),
        "W0": ml.make_world("H", p4w, a3w, L0, L0a, s_L=0.0),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=pre["calibration"]["sL_star"]),
        "A3": ml.make_world("A3", p4w, a3w, L0, L0a),
        "Hc": mp.make_posthoc_world("Hc", p4w, L0),
        "P4c": mp.make_posthoc_world("P4c", p4w, L0),
        "P4v": mp.make_posthoc_world("P4v", p4w, L0),
    }
    if fJ == "ok" and abs(math.exp(ll) - pre["calibration"]["lam_star"]) > 1e-9:
        worlds["J2star"] = ml.make_world("J", p4w, a3w, L0, L0a, lam=float(math.exp(ll)))
    if fH == "ok" and abs(sl - pre["calibration"]["sL_star"]) > 1e-9:
        worlds["H2star"] = ml.make_world("H", p4w, a3w, L0, L0a, s_L=float(sl))
    ev = {}
    for nm, w in worlds.items():
        rows = []
        for s in range(args.n_eval):
            st, _ = run_world(w, 300 + s)
            rows.append(st)
        ev[nm] = rows
        log(f"  eval {nm}: P0(13)={np.median([e['P0'].get('13', np.nan) for e in rows]):.3f} "
            f"S1(13)={np.median([e['S1'].get('13', np.nan) for e in rows]):.3f} "
            f"S3(13)={np.nanmedian([e['S3'].get('13', np.nan) for e in rows]):.3f} "
            f"S3s(26)={np.nanmedian([e['S3_s'].get('26', np.nan) for e in rows]):.3f} "
            f"S4(13|lag2)={np.nanmedian([e['S4'].get('13|lag2', np.nan) for e in rows]):.3f} "
            f"S5(52) ratio={np.nanmedian([e['S5'].get('52', {}).get('ratio', np.nan) for e in rows]):.3f}")
        res["eval"] = ev
        out_path.write_text(json.dumps(_jsonable(res), indent=1))

    # 3. identification on the new worlds
    idres = {}
    for nm in [k for k in ("Hc", "P4c", "P4v", "J2star", "H2star") if k in worlds]:
        w = worlds[nm]
        w.T = T
        rows = []
        for s in range(args.n_id):
            Xs, Rs, fls, ids = w(700 + s)
            pe = cr.estimate_common(Xs, Rs, K=K, floors=fls, spec_b=sbp, refine_drift=False,
                                    innov_mode="empirical", asymmetry=False, scale_moment="meta")
            j = (pe.diag or {}).get("jumps", {})
            rows.append(dict(seed=700 + s, active=bool(j.get("active", False)),
                             gap_share=float(j.get("gap_share", float("nan"))),
                             lam_c=float(j.get("lam_c", float("nan"))), jump_c=float(pe.jump_c),
                             sigma_L0=float(pe.sigma_L0), s_vol=float(pe.s_vol)))
        idres[nm] = rows
        log(f"  ident {nm}: gap_share median={np.median([r['gap_share'] for r in rows]):.3f} "
            f"active {sum(r['active'] for r in rows)}/{len(rows)}")
        res["ident"] = idres
        out_path.write_text(json.dumps(_jsonable(res), indent=1))
    res["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(_jsonable(res), indent=1))
    log(f"saved {out_path.name}")


if __name__ == "__main__":
    main()
