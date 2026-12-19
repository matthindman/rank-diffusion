#!/usr/bin/env python3
"""Smoke test of gbm_forecaster.forecast_gbm on one development origin (development data only).

    python -u smoke_test_gbm.py [panel] [origin_index]

Checks: output shapes and units (members in X - med_K units at T0-1+h), determinism for a fixed seed,
runtime per origin, and the X-CRPS / exact cov90 of the cohort against a no-change point forecast.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path.insert(0, str(ROOT / "llm_fitting"))
sys.path.insert(0, str(ROOT / "llm_fitting/runs/2026-11-25_common_model"))
sys.path.insert(0, str(HERE))

import round3_gold_benchmark as gold  # noqa: E402
from gbm_forecaster import forecast_gbm  # noqa: E402


def main():
    pn = sys.argv[1] if len(sys.argv) > 1 else "facebook_a"
    oi = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    cfg = gold.PANELS[pn]
    data, _ = gold.load_cached(pn)
    X, R, floors, K = data["X"], data["R"], data["floors"], int(data["K"])
    T, N = X.shape
    horizons = cfg["horizons"]
    min_train = 78 if T >= 180 else (36 if T >= 80 else 22)
    origins = np.unique(np.round(np.linspace(min_train, T - max(horizons) - 1, 5)).astype(int)).tolist()
    T0 = origins[oi]
    print(f"{pn}: T={T} N={N} K={K} origins={origins} -> T0={T0}", flush=True)
    med_K = np.array([np.nanmedian(X[t, np.isfinite(R[t]) & (R[t] <= K)]) for t in range(T)])
    Xr = X - med_K[:, None]
    X_tr, R_tr, fl_tr = X[:T0], R[:T0], floors[:T0]
    pen = np.where(np.isfinite(R_tr), R_tr, fl_tr[:, None])
    pr = np.mean(pen, axis=0)
    pr_ord = np.empty(N, dtype=int)
    pr_ord[np.argsort(pr, kind="stable")] = np.arange(1, N + 1)
    all_K = np.flatnonzero((pr_ord <= K) & np.isfinite(X[T0 - 1]))
    t1 = time.time()
    fc, info = forecast_gbm(X_tr, R_tr, fl_tr, K, horizons, all_K, n_ens=39, seed=9000 + 100 * oi,
                            return_info=True)
    dt = time.time() - t1
    print(f"forecast_gbm: {dt:.1f}s for {len(horizons)} horizons, cohort {all_K.size}", flush=True)
    t2 = time.time()
    fc2 = forecast_gbm(X_tr, R_tr, fl_tr, K, horizons, all_K, n_ens=39, seed=9000 + 100 * oi)
    print(f"second call {time.time() - t2:.1f}s; deterministic: "
          f"{all(np.array_equal(fc[h], fc2[h], equal_nan=True) for h in horizons)}", flush=True)
    for h in horizons:
        ens = fc[h]
        assert ens.shape == (all_K.size, 39), ens.shape
        y = Xr[T0 - 1 + h, all_K]
        ok = np.isfinite(y)
        yt, e = y[ok], ens[ok]
        crps = float(np.mean(gold.fair_ensemble_crps(yt, e)))
        es = np.sort(e, axis=1)
        cov = float(np.mean((yt >= es[:, 1]) & (yt <= es[:, 37])))
        nc = Xr[T0 - 1, all_K][ok]
        mae_med = float(np.mean(np.abs(es[:, 19] - yt)))
        mae_nc = float(np.mean(np.abs(nc - yt)))
        print(f"  h={h:>2}: n_truth={ok.sum():5d}  X-CRPS={crps:.4f}  cov90={cov:.3f}  width={np.mean(es[:,37]-es[:,1]):.3f}  "
              f"MAE(median member)={mae_med:.4f}  MAE(no-change)={mae_nc:.4f}  "
              f"mean(y)={yt.mean():+.3f} mean(median member)={es[:,19].mean():+.3f}  info={info[h]}", flush=True)


if __name__ == "__main__":
    main()
