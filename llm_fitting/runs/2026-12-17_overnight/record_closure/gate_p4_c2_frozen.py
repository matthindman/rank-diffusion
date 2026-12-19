#!/usr/bin/env python3
"""Exact frozen Gate v1 for the 9-scalar arms P4_m3_9sc and C2_9sc_pure_param, paired with M0_R6.

MAIN-SESSION COPY (2026-12-17, 21:40 JST) of fork A's gate_p4_c2.py, made because fork A was blocked on a
permission prompt for an hour. Three changes, none to scoring: (1) the model module is pinned to the frozen
fdaf0be copy (the working copy carries another session's uncommitted jump_dist change; jumpdist_identity.py
showed at 21:45 that it leaves every M0_R6 and P4_m3_9sc parameter bit-identical on all four development
panels, but the frozen copy is used regardless); (2) fork A's pending fix n_scalars -> n_free_scalars(); (3) C2 at a split where its frozen constructor
raises ZeroDivisionError is recorded as not constructible (as in the Hacker News runner, amendment A1).
Record closure, overnight 2026-12-17 (fork A, Goal 4, task 1).

Everything that scores is reused UNCHANGED from
llm_fitting/runs/2026-11-25_common_model/round3_frozen_gate.py (imported, not copied):
  - load_cached, emp_dist_from_R, sim_dist_common
  - the split calendar rk._gate_windows(T, 5), test_len, horizons (1, 4, 13) < test_len
  - rk._moments, rk.MOM_FLOOR, rk._boot_ci(B=2000) on the held-out |dRank(h0)|
  - the historical-mobility ("persistence") baseline = train-window movement
  - filter_endpoints(..., floors_tr=fl_tr) and sim seeds seed_offset = 1000 * split_index
Only the parameters differ. Per split:
  - M0_R6 and P4_m3_9sc come from round10_council/parsimony_fit_helper.fit_all_arms (unmodified;
    its ARMS list is filtered to the two arms used so the ten unused refits are skipped -- each arm
    is an independent closure call, so the two kept arms are bit-identical to the full call);
  - C2_9sc_pure_param comes from round10_council/parsimony_combo_check.fit_combo_arms (unmodified).
The seeds are those of the recorded Round 6 gate (round6_meta/final_bench), so M0_R6 should reproduce
it exactly; the script reports the per-split difference against that file.

Development caches only. No sealed data.

Usage: python -u gate_p4_c2.py --panel facebook_a [--arms M0_R6,P4_m3_9sc,C2_9sc_pure_param]
"""
from __future__ import annotations

import argparse
import gc
import json
import math
import resource
import sys
import time
from pathlib import Path

import numpy as np
from scipy.stats import wasserstein_distance

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
CM = ROOT / "llm_fitting" / "runs" / "2026-11-25_common_model"
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(CM))
sys.path.insert(0, str(CM / "round10_council"))
FROZEN = HERE.parent / "hn_prospective" / "frozen"  # = fdaf0be:llm_fitting/common_rankdiff.py (sha 3ac654e2...)
sys.path.insert(0, str(FROZEN))

import common_rankdiff as cr  # noqa: E402
assert Path(cr.__file__).resolve().parent == FROZEN.resolve(), cr.__file__
import rankdiff_kalman as rk  # noqa: E402
import round3_frozen_gate as rfg  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402
import parsimony_combo_check as pcc  # noqa: E402

RECORDED = CM / "round6_meta" / "final_bench" / "candidate_frozen_gate_results.json"
ALL_ARMS = ["M0_R6", "P4_m3_9sc", "C2_9sc_pure_param"]
SCALARS = ("sigma_L0", "beta", "phi", "a_xi", "b_xi", "a_obs", "b_obs", "s_vol",
           "jump_lam", "jump_c", "a_abs", "b_abs", "lam_exit", "innov_mode")


def _rss_mb() -> float:
    # macOS ru_maxrss is in bytes
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6


def _params_equal(p, q) -> bool:
    for f in SCALARS:
        if getattr(p, f) != getattr(q, f):
            return False
    return bool(np.array_equal(p.drift_z, q.drift_z) and np.array_equal(p.drift_g, q.drift_g))


def run_panel(pn: str, arms: list[str], n_splits: int = 5, reps: int = 20, boot: int = 2000) -> dict:
    cfg = rfg.PANELS[pn]
    print(f"\n================ EXACT FROZEN GATE v1 (record closure): {pn} arms={arms} ================", flush=True)
    data, sb = rfg.load_cached(pn)
    X = data["X"].astype(np.float64)
    R = data["R"].astype(np.float64)
    floors = data["floors"].astype(np.float64)
    K = int(data["K"])
    T, N = X.shape
    sbx = sb if cfg["spec_b"] else None

    origins, test_len = rk._gate_windows(T, n_splits)
    hor = [h for h in (1, 4, 13) if h < test_len]
    keys = [f"dRank{h}" for h in hor] + ["RACF1"] + [f"coll{c}" for c in (1, 5, 20)]
    print(f"  T={T} N={N} K={K} test_len={test_len} origins={list(origins)} hor={hor}", flush=True)

    keep_pfh = [a for a in ("M0_R6", "P4_m3_9sc") if a in arms]
    if "M0_R6" not in keep_pfh:
        keep_pfh = ["M0_R6"] + keep_pfh  # M0_R6 is always fitted: it is the paired reference
    pfh_arms_full = list(pfh.ARMS)
    pfh.ARMS = [a for a in pfh_arms_full if a[0] in keep_pfh]

    splits_out = []
    for si, T0 in enumerate(origins):
        ts = time.time()
        X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
        R_te = R[T0:T0 + test_len]

        ed, erf, ec = rfg.emp_dist_from_R(R_te, hor)
        td, trf, tc = rfg.emp_dist_from_R(R_tr, hor)
        em = rk._moments(ed, erf, ec, hor)
        bm = rk._moments(td, trf, tc, hor)
        kk = [k for k in keys if np.isfinite(em.get(k, np.nan)) and abs(em[k]) >= rk.MOM_FLOOR]
        be_vec = {k: abs(bm[k] - em[k]) / max(abs(em[k]), 1e-6) for k in kk if np.isfinite(bm.get(k, np.nan))}
        be = float(np.mean(list(be_vec.values())))
        h0 = hor[0]
        lo, hi = rk._boot_ci(ed[h0], B=boot)

        t_fit = time.time()
        fitted = pfh.fit_all_arms(X_tr, R_tr, K, floors=fl_tr, spec_b=sbx)
        params = {a: fitted[a] for a in keep_pfh}
        m0_same_combo = None
        if "C2_9sc_pure_param" in arms:
            try:
                combo = pcc.fit_combo_arms(X_tr, R_tr, K, floors=fl_tr, spec_b=sbx)
                params["C2_9sc_pure_param"] = combo["C2_9sc_pure_param"]
                m0_same_combo = _params_equal(combo["M0_R6"], params["M0_R6"])
                del combo
            except ZeroDivisionError:
                print("    C2 not constructible at this split (Gaussian base fit has no jumps)", flush=True)
        del fitted
        fit_sec = time.time() - t_fit

        arm_rows = {}
        for an in ["M0_R6"] + [a for a in arms if a != "M0_R6" and a in params]:
            p = params[an]
            f = cr.filter_endpoints(X_tr, R_tr, p, floors_tr=fl_tr)
            sd, srf, sc = rfg.sim_dist_common(f, p, test_len, hor, reps=reps, seed_offset=1000 * si)
            sm = rk._moments(sd, srf, sc, hor)
            e_vec = {k: abs(sm[k] - em[k]) / max(abs(em[k]), 1e-6) for k in kk if np.isfinite(sm.get(k, np.nan))}
            e = float(np.mean(list(e_vec.values())))
            in_ci = bool(np.isfinite(lo) and lo <= sm[f"dRank{h0}"] <= hi)
            w1 = float(wasserstein_distance(ed[h0], sd[h0])) if ed[h0].size and sd[h0].size else float("nan")
            arm_rows[an] = dict(
                rel=e, in_ci=in_ci, w1=w1, sm=sm, err_vec=e_vec,
                params={f: (getattr(p, f) if f == "innov_mode" else float(getattr(p, f))) for f in SCALARS},
                n_free_scalars=int(p.n_free_scalars()),
            )
            del f, sd
            gc.collect()

        line = " | ".join(f"{an}={arm_rows[an]['rel']:.4f}{'*' if arm_rows[an]['in_ci'] else ' '}" for an in arm_rows)
        print(f"    split {si} T0={T0:3d} | base={be:.4f} | {line} | fit {fit_sec:.0f}s, split {time.time()-ts:.0f}s, "
              f"maxRSS {_rss_mb():.0f} MB, M0==combo M0: {m0_same_combo}", flush=True)
        splits_out.append(dict(
            T0=int(T0), base_rel=be, err_vec_base=be_vec, em=em, bm=bm, ci_h0=[lo, hi],
            arms=arm_rows, fit_sec=fit_sec, m0_equals_combo_m0=m0_same_combo,
        ))

    pfh.ARMS = pfh_arms_full

    res = dict(panel=pn, T=T, N=N, K=K, test_len=int(test_len), origins=[int(o) for o in origins], hor=hor,
               base_rel=float(np.mean([s["base_rel"] for s in splits_out])),
               base_sd=float(np.std([s["base_rel"] for s in splits_out])),
               arms={}, splits=splits_out)
    m0 = np.array([s["arms"]["M0_R6"]["rel"] for s in splits_out])
    base = np.array([s["base_rel"] for s in splits_out])
    for an in ["M0_R6"] + [a for a in arms if a != "M0_R6"]:
        if not all(an in s["arms"] for s in splits_out):
            res["arms"][an] = dict(not_constructible_splits=[i for i, s in enumerate(splits_out) if an not in s["arms"]])
            continue
        v = np.array([s["arms"][an]["rel"] for s in splits_out])
        d = v - m0
        res["arms"][an] = dict(
            rel=float(np.mean(v)), sd=float(np.std(v)),  # np.std (ddof=0) as in round3_frozen_gate
            cov=float(np.mean([s["arms"][an]["in_ci"] for s in splits_out])),
            wins_base=int(np.sum(v < base)),
            per_split=v.tolist(),
            diff_vs_M0=d.tolist(), diff_vs_M0_mean=float(np.mean(d)), diff_vs_M0_sd=float(np.std(d, ddof=1)) if d.size > 1 else 0.0,
            wins_vs_M0=int(np.sum(v < m0)), ties_vs_M0=int(np.sum(v == m0)),
        )

    # Reproduction check against the recorded Round 6 gate (same seeds, same calendar)
    if RECORDED.exists():
        rec = json.loads(RECORDED.read_text()).get(pn)
        if rec is not None:
            rec_s2 = np.array([s["s2_rel"] for s in rec["splits"]])
            rec_base = np.array([s["base_rel"] for s in rec["splits"]])
            res["recorded_r6"] = dict(
                s2_rel=float(rec["s2_rel"]), s2_sd=float(rec["s2_sd"]), s2_cov=float(rec["s2_cov"]),
                s2_wins=int(rec["s2_wins_base"]), per_split=rec_s2.tolist(),
                origins_match=[int(o) for o in rec["origins"]] == res["origins"],
                max_abs_diff_s2=float(np.max(np.abs(rec_s2 - m0))),
                max_abs_diff_base=float(np.max(np.abs(rec_base - base))),
                cov_match=[bool(s["in_ci_s2"]) for s in rec["splits"]] == [bool(s["arms"]["M0_R6"]["in_ci"]) for s in splits_out],
            )

    print(f"  SUMMARY {pn}: base={res['base_rel']:.4f}±{res['base_sd']:.4f}", flush=True)
    for an, a in res["arms"].items():
        if "rel" not in a:
            print(f"    {an:18s} not constructible at splits {a['not_constructible_splits']}", flush=True)
            continue
        print(f"    {an:18s} rel={a['rel']:.4f}±{a['sd']:.4f} cov={a['cov']*100:.0f}% wins_base={a['wins_base']}/5 "
              f"dM0={a['diff_vs_M0_mean']:+.4f} (SD {a['diff_vs_M0_sd']:.4f}) wins_vs_M0={a['wins_vs_M0']}/5", flush=True)
    if "recorded_r6" in res:
        r = res["recorded_r6"]
        print(f"    recorded R6 S2={r['s2_rel']:.4f}±{r['s2_sd']:.4f}; max|M0-recorded| per split={r['max_abs_diff_s2']:.2e}; "
              f"base diff={r['max_abs_diff_base']:.2e}; coverage pattern match={r['cov_match']}", flush=True)
    del X, R, floors, data
    gc.collect()
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--panel", required=True, choices=list(rfg.PANELS.keys()))
    ap.add_argument("--arms", default=",".join(ALL_ARMS))
    ap.add_argument("--reps", type=int, default=20)
    ap.add_argument("--boot", type=int, default=2000)
    ap.add_argument("--tag", default="")
    a = ap.parse_args()
    arms = a.arms.split(",")
    t0 = time.time()
    res = run_panel(a.panel, arms, n_splits=5, reps=a.reps, boot=a.boot)
    res["elapsed_sec"] = round(time.time() - t0, 1)
    res["max_rss_mb"] = round(_rss_mb(), 1)
    res["reps"], res["boot"] = a.reps, a.boot
    out = HERE / f"gate_p4_c2_frozen_{a.panel}{a.tag}.json"
    out.write_text(json.dumps(res, indent=2, default=float))
    print(f"\nSaved -> {out} ({res['elapsed_sec']:.0f}s, max RSS {res['max_rss_mb']:.0f} MB)", flush=True)


if __name__ == "__main__":
    main()
