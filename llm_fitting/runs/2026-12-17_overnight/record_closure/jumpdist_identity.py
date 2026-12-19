#!/usr/bin/env python3
"""Record closure (main session, 2026-12-17): does the working copy's uncommitted jump_dist change
alter the DEFAULT (scale_moment='meta') fits of M0_R6 and P4_m3_9sc?

fdaf0be (committed champion): the jump calibration's Monte Carlo increment ratio always draws Laplace
jump marks with the surge rank law (_surge_scale_of). The simulator and the closed-form drift, by
default, use Gaussian marks with the jump rank law (_jump_scale_of). The working copy, uncommitted and
by another session (file time 2026-11-27 19:00), makes the calibration follow jump_dist: Gaussian
plus the jump rank law under the meta default. This script fits both arms with ONE module per process
and writes every parameter, so two runs can be compared field by field.

    python jumpdist_identity.py frozen  <panel>   # hn_prospective/frozen = fdaf0be
    python jumpdist_identity.py working <panel>   # llm_fitting/common_rankdiff.py (working copy)
"""
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
which, pn = sys.argv[1], sys.argv[2]
mod_dir = HERE.parent / "hn_prospective" / "frozen" if which == "frozen" else ROOT / "llm_fitting"
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model/round10_council"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(mod_dir))
import common_rankdiff as cr  # noqa: E402
assert Path(cr.__file__).resolve().parent == mod_dir.resolve(), cr.__file__
import round3_gold_benchmark as gold  # noqa: E402
import parsimony_fit_helper as pfh  # noqa: E402

cfg = gold.PANELS[pn]
data, sb = gold.load_cached(pn)
X, R, fl = data["X"].astype(float), data["R"].astype(float), data["floors"].astype(float)
K = int(data["K"])
full = list(pfh.ARMS)
pfh.ARMS = [a for a in full if a[0] in ("M0_R6", "P4_m3_9sc")]
fit = pfh.fit_all_arms(X, R, K, floors=fl, spec_b=sb if cfg.get("spec_b") else None)
out = {}
for an in ("M0_R6", "P4_m3_9sc"):
    p = fit[an]
    d = {}
    for f in p.__dataclass_fields__:
        v = getattr(p, f)
        if isinstance(v, np.ndarray):
            d[f] = v.astype(float).tolist()
        elif isinstance(v, (int, float, np.floating, np.integer)):
            d[f] = float(v)
        else:
            d[f] = str(v)
    out[an] = d
(HERE / f"jumpdist_params_{which}_{pn}.json").write_text(json.dumps(out))
print(which, pn, {an: {k: round(out[an][k], 5) for k in ("sigma_L0", "a_xi", "a_obs", "s_vol", "jump_lam", "jump_c")} for an in out})
