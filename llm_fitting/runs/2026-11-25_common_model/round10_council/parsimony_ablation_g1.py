#!/usr/bin/env python3
"""Goal 1 (20 paired seeds) Parsimony & Mechanism Ablation across all 4 DEVELOPMENT panels."""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import common_rankdiff as cr  # noqa: E402
import round3_gold_benchmark as gold  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402

OUT = Path(__file__).resolve().parent / "parsimony_g1_results.json"


def main():
    t0 = time.time()
    n_seeds = 20
    only_arms = None
    if len(sys.argv) >= 3 and sys.argv[1] == "--only":
        only_arms = set(sys.argv[2].split(","))
    if only_arms is not None and OUT.exists():
        results = json.loads(OUT.read_text())
    else:
        results = {"n_seeds": n_seeds, "arms": [a[0] for a in pfh.ARMS], "panels": {}}

    for pn, cfg in gold.PANELS.items():
        tp = time.time()
        data, sb = gold.load_cached(pn)
        X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
        T = X.shape[0]
        emp = gold.structure_stats(X, R, K, cfg) if (pn not in results["panels"]) else results["panels"][pn]["emp"]

        arms_p = pfh.fit_all_arms(X, R, K, floors=floors, spec_b=sb if cfg["spec_b"] else None)

        nb = T // cfg["block"]
        start = T - nb * cfg["block"]
        m_blk0 = gold.wmean(X, start, start + cfg["block"], min(cfg["pres"], 0.75))
        with np.errstate(all="ignore"):
            m_all = np.nanmean(X, axis=0)
        fill_v = float(np.nanmin(m_all))
        m_blk0 = np.where(np.isfinite(m_blk0), m_blk0, np.where(np.isfinite(m_all), m_all, fill_v))

        p_res = results["panels"].get(pn, {"emp": emp, "arms": {}})
        print(f"\n=== GOAL 1 PARSIMONY ABLATION: {pn} (20 paired seeds, only={only_arms}) ===")
        print(f"  EMP: bnd={emp['boundary_ratio']:.3f} | t10={emp['turnover']['10']:.3f} k64={emp['turnover'][str(K//64)]:.3f} "
              f"k4={emp['turnover'][str(K//4)]:.3f} | r1={emp['occ_change']['1']:.3f} | hd={emp['head_share']:.3f} | "
              f"dep={emp['dep_rate']:.4f} (imm={emp['dep_imm_cross_frac']:.3f} ret={emp['dep_return13_frac']:.3f} term={emp['dep_terminal_frac']:.3f})")
        print(f"  {'Arm':<18} {'sc':>2} | {'bnd':>5} | {'t10':>5} {'k64':>5} {'k4':>5} | {'r1':>5} | {'hd':>5} | {'dep':>6} (imm / ret / trm)")
        print("  " + "-" * 96)

        for name, acfg in pfh.ARMS:
            if only_arms is not None and name not in only_arms:
                continue
            p = arms_p[name]
            L0_dec = cr.deconvolve_starting_ladder(p, m_blk0, block=cfg["block"], iters=5)
            if not acfg.get("analytic_drift"):
                dz_d, dg_d, _ = cr._refine_drift_smooth(p, L0_dec)
                p = cr.replace(p, drift_z=dz_d, drift_g=dg_d)
            apply_abs = not acfg.get("no_absence", False)
            sims = []
            for sd in range(n_seeds):
                Xs, Rs, ids_s = cr.simulate_common_panel(p, L0_dec, T_sim=T, seed=300 + sd, apply_absence=apply_abs)
                sims.append(gold.structure_stats(Xs, Rs, K, cfg, ids=ids_s))
            agg = gold._agg_structure_sims(sims)
            p_res["arms"][name] = dict(
                sc=acfg["sc"],
                params=dict(sigma_L0=p.sigma_L0, beta=p.beta, phi=p.phi, a_xi=p.a_xi, b_xi=p.b_xi,
                            a_obs=p.a_obs, b_obs=p.b_obs, s_vol=p.s_vol, jump_lam=p.jump_lam,
                            jump_c=p.jump_c, a_abs=p.a_abs, b_abs=p.b_abs, lam_exit=p.lam_exit),
                agg=agg,
            )
            print(f"  {name:<18} {acfg['sc']:>2} | {agg['boundary_ratio']['median']:5.3f} | "
                  f"{agg['turnover']['10']['median']:5.3f} {agg['turnover'][str(K//64)]['median']:5.3f} "
                  f"{agg['turnover'][str(K//4)]['median']:5.3f} | {agg['occ_change']['1']['median']:5.3f} | "
                  f"{agg['head_share']['median']:5.3f} | {agg['dep_rate']['median']:6.4f} "
                  f"({agg['dep_imm_cross_frac']['median']:.3f}/{agg['dep_return13_frac']['median']:.3f}/{agg['dep_terminal_frac']['median']:.3f})")
        results["panels"][pn] = p_res
        print(f"  [{pn} done in {time.time()-tp:.1f}s]", flush=True)

    results["elapsed_sec"] = round(time.time() - t0, 1)
    OUT.write_text(json.dumps(results, indent=2))
    print(f"\nSaved {OUT} ({time.time()-t0:.1f}s)")


if __name__ == "__main__":
    main()
