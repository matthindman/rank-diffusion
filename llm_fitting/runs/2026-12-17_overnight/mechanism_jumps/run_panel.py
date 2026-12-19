#!/usr/bin/env python3
"""Goal 2 per-panel runner: data statistics + bootstrap, P4/A3 fits, calibration of J* and H*,
20-seed evaluation of P4, J*, W0, H*, A3, and the identification check (estimate_common, meta)
on P4, J*, W0 and H* worlds. Declared in PREDICTIONS.md before any run.

usage: python -u run_panel.py <panel> [--n-eval 20] [--n-cal 4] [--n-id 5] [--tag TAG]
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

cr, gold = ml.cr, ml.gold
HERE = Path(__file__).resolve().parent
SUITE_A = HERE.parents[1] / "2026-11-25_common_model/round10_council/parsimony_g1_results.json"

H_GRID = [0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0]
J_GRID = [0.02, 0.01, 0.005, 0.0025, 0.00125]
PKEYS = ["sigma_L0", "beta", "phi", "a_xi", "b_xi", "a_obs", "b_obs", "s_vol", "jump_lam", "jump_c",
         "a_abs", "b_abs", "lam_exit"]


def _params(p):
    return {k: float(getattr(p, k)) for k in PKEYS}


def _jsonable(o):
    if isinstance(o, dict):
        return {str(k): _jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_jsonable(v) for v in o]
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, np.ndarray):
        return _jsonable(o.tolist())
    if isinstance(o, float) and not math.isfinite(o):
        return None
    return o


def _interp_cross(xs, fs, target):
    """First crossing of target scanning from xs[0] (the smooth end); returns (x*, flag)."""
    fs = np.asarray(fs, float)
    if not np.isfinite(target):
        return xs[0], "no_target"
    if target <= fs[0]:
        return xs[0], "target_below_grid_start"
    for i in range(1, len(xs)):
        if np.isfinite(fs[i]) and fs[i] >= target:
            f0, f1 = fs[i - 1], fs[i]
            w = (target - f0) / (f1 - f0) if f1 > f0 else 1.0
            return xs[i - 1] + w * (xs[i] - xs[i - 1]), "ok"
    return xs[-1], "unreachable_grid_end"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("panel")
    ap.add_argument("--n-eval", type=int, default=20)
    ap.add_argument("--n-cal", type=int, default=4)
    ap.add_argument("--n-id", type=int, default=5)
    ap.add_argument("--tag", default="")
    ap.add_argument("--skip-ident", action="store_true")
    args = ap.parse_args()
    pn = args.panel
    cfg = gold.PANELS[pn]
    out_path = HERE / f"results_{pn}{args.tag}.json"
    t0 = time.time()

    def log(msg):
        print(f"[{pn} {time.time() - t0:7.1f}s] {msg}", flush=True)

    data, sb = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T = X.shape[0]
    sbp = sb if cfg["spec_b"] else None
    res = {"panel": pn, "T": int(T), "K": K, "N": int(X.shape[1]), "args": vars(args)}

    # 1. data statistics + entity bootstrap
    d_out, parts, es = ml.all_stats(X, R, floors, K, keep_parts=True)
    res["data"] = d_out
    res["data_boot"] = ml.bootstrap_data(d_out, parts, es, B=200)
    target = ml.calib_target(d_out["P0"])
    res["calib_target"] = target
    del parts, es
    log(f"data stats done; target mean log P0(13..52) = {target:.4f}")

    # 2. fits (P4 and A3 exactly as Suite A) and world preparation
    p4, a3 = ml.fit_p4_a3(X, R, K, floors, sbp)
    rec = {}
    if SUITE_A.exists():
        js = json.loads(SUITE_A.read_text())
        arms = js["panels"].get(pn, {}).get("arms", {})
        for nm, p in (("P4_m3_9sc", p4), ("A3_s2var", a3)):
            if nm in arms:
                r = arms[nm]["params"]
                rec[nm] = {k: float(getattr(p, k)) - float(r[k]) for k in PKEYS if k in r}
    jd = (p4.diag or {}).get("jumps", {})
    res["fit"] = dict(P4=_params(p4), A3=_params(a3), diff_vs_suiteA=rec,
                      data_gap_share=float(jd.get("gap_share", float("nan"))),
                      data_jump_active=bool(jd.get("active", False)),
                      data_lam_c=float(jd.get("lam_c", float("nan"))),
                      P4_planted_jump_share=ml.planted_jump_share(p4))
    p4w, L0 = ml.world_ready(p4, X, cfg)
    a3w, L0a = ml.world_ready(a3, X, cfg)
    lamc = float(p4w.jump_lam * p4w.jump_c)
    res["fit"]["lam_c_P4"] = lamc
    log(f"fits done: P4 sigma_L0={p4.sigma_L0:.4f} jump_c={p4.jump_c:.4f} gap_share(data)={res['fit']['data_gap_share']:.3f} "
        f"planted share={res['fit']['P4_planted_jump_share']:.3f}; max |diff vs Suite A| P4="
        f"{max([abs(v) for v in rec.get('P4_m3_9sc', {0: 0}).values()]):.2e}")

    def sim_stats(world, seed, full=True):
        world.T = T
        Xs, Rs, fls, ids = world(seed)
        st = ml.all_stats(Xs, Rs, fls, K, ids=ids, full=full, p0_hs=ml.P0_HS if full else (13, 26, 52))
        return st

    # 3. calibration of H* (s_L) and J* (lambda) to the data's mean log P0 over h = 13..52
    cal = {"H": {}, "J": {}}
    cal_seeds = [500 + i for i in range(args.n_cal)]
    for sL in H_GRID:
        w = ml.make_world("H", p4w, a3w, L0, L0a, s_L=sL)
        vals = [ml.calib_target(sim_stats(w, s, full=False)["P0"]) for s in cal_seeds]
        cal["H"][str(sL)] = float(np.mean(vals))
        log(f"  cal H s_L={sL:.2f}: {cal['H'][str(sL)]:.4f} (target {target:.4f})")
    for lam in J_GRID:
        w = ml.make_world("J", p4w, a3w, L0, L0a, lam=lam)
        vals = [ml.calib_target(sim_stats(w, s, full=False)["P0"]) for s in cal_seeds]
        cal["J"][str(lam)] = float(np.mean(vals))
        log(f"  cal J lam={lam:.5f}: {cal['J'][str(lam)]:.4f} (target {target:.4f})")
    sL_star, fH = _interp_cross(H_GRID, [cal["H"][str(s)] for s in H_GRID], target)
    loglam_star, fJ = _interp_cross([math.log(l) for l in J_GRID], [cal["J"][str(l)] for l in J_GRID], target)
    lam_star = float(math.exp(loglam_star))
    cal.update(sL_star=float(sL_star), H_flag=fH, lam_star=lam_star, J_flag=fJ)
    res["calibration"] = cal
    log(f"calibrated: s_L*={sL_star:.3f} ({fH}); lambda*={lam_star:.5f} ({fJ})")

    # 4. evaluation, 20 seeds per world
    worlds = {
        "P4": ml.make_world("J", p4w, a3w, L0, L0a, lam=None),
        "Jstar": ml.make_world("J", p4w, a3w, L0, L0a, lam=lam_star),
        "W0": ml.make_world("H", p4w, a3w, L0, L0a, s_L=0.0),
        "Hstar": ml.make_world("H", p4w, a3w, L0, L0a, s_L=sL_star),
        "A3": ml.make_world("A3", p4w, a3w, L0, L0a),
    }
    ev = {}
    for nm, w in worlds.items():
        ev[nm] = [sim_stats(w, 300 + s) for s in range(args.n_eval)]
        log(f"  eval {nm}: P0(13)={np.median([e['P0'].get('13', np.nan) for e in ev[nm]]):.3f} "
            f"S1(13)={np.median([e['S1'].get('13', np.nan) for e in ev[nm]]):.3f} "
            f"S2(13)={np.median([e['S2'].get('13', np.nan) for e in ev[nm]]):.3f} "
            f"S3(13)={np.nanmedian([e['S3'].get('13', np.nan) for e in ev[nm]]):.3f}")
        res["eval"] = ev
        out_path.write_text(json.dumps(_jsonable(res), indent=1))

    # 5. identification check: estimate_common (meta) on simulated panels
    if not args.skip_ident:
        idres = {}
        for nm in ("P4", "Jstar", "W0", "Hstar"):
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
                                 lam_c=float(j.get("lam_c", float("nan"))),
                                 jump_lam=float(pe.jump_lam), jump_c=float(pe.jump_c),
                                 sigma_L0=float(pe.sigma_L0), s_vol=float(pe.s_vol), phi=float(pe.phi)))
                del Xs, Rs, ids
            idres[nm] = rows
            log(f"  ident {nm}: gap_share median={np.median([r['gap_share'] for r in rows]):.3f} "
                f"active {sum(r['active'] for r in rows)}/{len(rows)} lam_c median={np.median([r['lam_c'] for r in rows]):.5f} "
                f"(planted lam_c {lamc if nm in ('P4', 'Jstar') else 0.0:.5f})")
            res["ident"] = idres
            out_path.write_text(json.dumps(_jsonable(res), indent=1))

    res["elapsed_sec"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(_jsonable(res), indent=1))
    log(f"saved {out_path.name}")


if __name__ == "__main__":
    main()
