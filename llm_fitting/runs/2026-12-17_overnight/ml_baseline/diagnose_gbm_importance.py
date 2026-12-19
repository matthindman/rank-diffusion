#!/usr/bin/env python3
"""Where does the gradient-boosted baseline's skill come from?  Grouped permutation importance of the
frozen gbm_ls_v1 location and scale models, out of time (fork C diagnostic, 2026-12-17; development
data only; not part of the frozen API and not a gate evaluation).

    python -u diagnose_gbm_importance.py [--origin -1] [--panels a,b]

For each panel, at one Suite A origin (default: the last), and each horizon, this replicates
gbm_forecaster._fit_horizon's rows, subsample, time split and stage-1 location model (fitted on the
early target weeks, truncated at the validation-chosen n*), cross-fits the scale model by entity
parity on the late (validation) rows, and scores the late rows:
  MAE of the location; CRPS of the location-scale predictive loc + s Z, Z on 99 mid-quantiles of the
  pooled out-of-sample standardized residuals (exact CRPS of that discrete law).
Then, for each feature group, its columns are permuted jointly across the late rows (3 repeats) and fed
  (a) to the location model only (scale held at its unpermuted value), and
  (b) to the scale model only (location held),
and the increases in MAE and CRPS are reported in % of the unpermuted value.
Groups: level_rank (level, log rank, log expanding permanent rank); recent_changes (1/2/4/13-week
changes and the four EWMA deviations); local_volatility (rolling median |1-week change| over 13 and 52
weeks); presence_history (absent flag, presence shares, run of weeks present, weeks observed).
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(HERE))

import round3_gold_benchmark as gold  # noqa: E402
import gbm_forecaster as gbm  # noqa: E402

GROUPS = {
    "level_rank": ["level_ff", "log_rank_t", "log_perm_rank_exp"],
    "recent_changes": ["chg_1", "chg_2", "chg_4", "chg_13", "dev_ewma_2", "dev_ewma_4", "dev_ewma_13", "dev_ewma_26"],
    "local_volatility": ["mad1_13", "mad1_52"],
    "presence_history": ["absent_t", "pres_13", "pres_52", "run_present", "n_obs"],
}
N_REP = 3


def predict_at(model, F, n):
    for k, pred in enumerate(model.staged_predict(F), start=1):
        if k == n:
            return pred
    return model.predict(F)


def crps_ls(y, loc, s, q, dq):
    """Exact CRPS of the discrete law loc + s q_j (equal weights) at y; dq = mean |q_j - q_k|."""
    m = loc[:, None] + s[:, None] * q[None, :]
    return np.mean(np.abs(m - y[:, None]), axis=1) - 0.5 * s * dq


def run(pn, oi_sel, log):
    cfg = gold.PANELS[pn]
    data, _ = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T, N = X.shape
    hz_all = list(cfg["horizons"])
    hz = [h for h in hz_all if h in (1, 4, 13)] + ([max(hz_all)] if max(hz_all) > 13 else [])
    min_train = 78 if T >= 180 else (36 if T >= 80 else 22)
    origins = np.unique(np.round(np.linspace(min_train, T - max(hz_all) - 1, 5)).astype(int)).tolist()
    oi = oi_sel if oi_sel >= 0 else len(origins) + oi_sel
    T0 = origins[oi]
    seed = 9000 + 100 * oi
    prep = gbm._Prep(X[:T0], R[:T0], floors[:T0], K)
    names = list(gbm.FEATURE_NAMES)
    out = {"panel": pn, "origin_index": oi, "T0": T0, "horizons": {}}
    for h in hz:
        th = time.time()
        Tt = prep.T
        cand = prep.obs[h:, :] & (prep.n_obs[: Tt - h, :] >= 1)
        tt, ii = np.nonzero(cand)
        rng = np.random.default_rng(1_000_003 * seed + h)
        if tt.size > gbm.ROW_CAP:
            sel = np.sort(rng.choice(tt.size, gbm.ROW_CAP, replace=False))
            tt, ii = tt[sel], ii[sel]
        y = (prep.Xr[tt + h, ii] - prep.Xff[tt, ii]).astype(np.float64)
        F = prep.features(tt, ii)
        cut = Tt - int(math.ceil(gbm.VAL_FRAC * (Tt - h)))
        late = (tt + h) >= cut
        early = ~late
        rs = lambda k: int((1_000_003 * seed + 31 * h + k) % (2 ** 31 - 1))  # noqa: E731
        loc1 = HistGradientBoostingRegressor(**gbm.LOC_PARAMS, random_state=rs(0)).fit(F[early], y[early])
        Fl, yl, il = F[late], y[late], ii[late]
        best, n_star = np.inf, None
        for k, pred in enumerate(loc1.staged_predict(Fl), start=1):
            mae = float(np.mean(np.abs(yl - pred)))
            if mae < best:
                best, n_star = mae, k
        n_star = max(gbm.MIN_ITER, n_star)
        loc = predict_at(loc1, Fl, n_star)
        r = yl - loc
        abs_r = np.abs(r)
        floor = gbm.SCALE_FLOOR_FRAC * max(float(np.median(abs_r)), 1e-6)
        par = (il % 2).astype(bool)
        sms = {}
        s = np.empty_like(r)
        for k_fold, a_mask in enumerate((par, ~par)):
            sm = HistGradientBoostingRegressor(**gbm.SCALE_PARAMS, random_state=rs(2 + k_fold)).fit(Fl[a_mask], abs_r[a_mask])
            sms[k_fold] = (sm, ~a_mask)
            s[~a_mask] = np.maximum(sm.predict(Fl[~a_mask]), floor)

        def scale_of(Fx):
            sx = np.empty(Fx.shape[0])
            for sm, b_mask in sms.values():
                sx[b_mask] = np.maximum(sm.predict(Fx[b_mask]), floor)
            return sx

        z = r / s
        q = np.quantile(z, (np.arange(99) + 0.5) / 99.0)
        dq = float(np.mean(np.abs(q[:, None] - q[None, :])))
        mae0 = float(np.mean(np.abs(r)))
        crps0 = float(np.mean(crps_ls(yl, loc, s, q, dq)))
        # constant-scale reference: how much of the CRPS skill is the scale model's
        s_const = np.full_like(s, float(np.median(abs_r)))
        z_c = r / s_const
        q_c = np.quantile(z_c, (np.arange(99) + 0.5) / 99.0)
        dq_c = float(np.mean(np.abs(q_c[:, None] - q_c[None, :])))
        crps_const_scale = float(np.mean(crps_ls(yl, loc, s_const, q_c, dq_c)))
        hres = {"n_rows": int(tt.size), "n_late": int(late.sum()), "n_star": int(n_star), "mae": mae0, "crps": crps0,
                "crps_constant_scale": crps_const_scale, "groups": {}}
        prng = np.random.default_rng(424242 + h)
        for g, cols in GROUPS.items():
            ci = [names.index(c) for c in cols]
            d_mae, d_crps_loc, d_crps_sc = [], [], []
            for _ in range(N_REP):
                perm = prng.permutation(Fl.shape[0])
                Fp = Fl.copy()
                Fp[:, ci] = Fl[perm][:, ci]
                lp = predict_at(loc1, Fp, n_star)
                d_mae.append(100.0 * (np.mean(np.abs(yl - lp)) - mae0) / mae0)
                d_crps_loc.append(100.0 * (np.mean(crps_ls(yl, lp, s, q, dq)) - crps0) / crps0)
                sp = scale_of(Fp)
                d_crps_sc.append(100.0 * (np.mean(crps_ls(yl, loc, sp, q, dq)) - crps0) / crps0)
            hres["groups"][g] = dict(loc_mae_pct=float(np.mean(d_mae)), loc_crps_pct=float(np.mean(d_crps_loc)),
                                     scale_crps_pct=float(np.mean(d_crps_sc)))
        out["horizons"][str(h)] = hres
        log(f"  {pn} o{oi} (T0={T0}) h={h}: n*={n_star} MAE={mae0:.4f} CRPS={crps0:.4f} "
            f"(constant scale {crps_const_scale:.4f}, {100 * (crps_const_scale - crps0) / crps0:+.1f}%) [{time.time() - th:.0f}s]\n    "
            + "; ".join(f"{g}: loc MAE {v['loc_mae_pct']:+.1f}% / loc CRPS {v['loc_crps_pct']:+.1f}% / scale CRPS {v['scale_crps_pct']:+.1f}%"
                        for g, v in hres["groups"].items()))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--panels", default=",".join(gold.PANELS.keys()))
    ap.add_argument("--origin", type=int, default=-1)
    a = ap.parse_args()
    res = {"gbm_version": gbm.VERSION, "groups": GROUPS, "n_rep": N_REP, "panels": {}}
    outp = HERE / f"gbm_importance_o{a.origin}.json"

    def log(m):
        print(m, flush=True)

    for pn in a.panels.split(","):
        res["panels"][pn] = run(pn, a.origin, log)
        outp.write_text(json.dumps(res, indent=1))
    log(f"saved {outp.name}")


if __name__ == "__main__":
    main()
