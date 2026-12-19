#!/usr/bin/env python3
"""Build compact, memory-safe lean universe caches (top 4K permanent-rank entities
plus item counts) for the three T9 DEVELOPMENT panels:
  - facebook_a (Era A: 2020-11-02..2022-06-27, K=3,500)
  - reddit_comments_ext (2018-12..2022-12, K=12,500)
  - reddit_submissions_long (2018-12..2022-12, K=5,000)

Strictly reads ONLY the three DEVELOPMENT files in /Volumes/T9/rank-diffusion-data/derived/.
ZERO contact with wikipedia or any sealed path.
Saves compact parquets in llm_fitting/runs/2026-12-19_helium_push/data/.
"""
from __future__ import annotations

import gc
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

OUT_DIR = Path(__file__).resolve().parent / "data"
OUT_DIR.mkdir(parents=True, exist_ok=True)
DERIVED = Path("/Volumes/T9/rank-diffusion-data/derived")

SPECS = [
    dict(
        name="facebook_a",
        path=DERIVED / "fb_weekly_rebuilt.parquet",
        K=3500,
        buffer_mult=4,
        count_col="post_count",
        date_min="2020-11-02",
        date_max="2022-06-27",
    ),
    dict(
        name="reddit_comments_ext",
        path=DERIVED / "reddit_comments_2018-12_2022-12_weekly_REGISTERED.parquet",
        K=12500,
        buffer_mult=4,
        count_col="comment_count",
        date_min=None,
        date_max=None,
    ),
    dict(
        name="reddit_submissions_long",
        path=DERIVED / "reddit_weekly_long.parquet",
        K=5000,
        buffer_mult=4,
        count_col="submission_count",
        date_min=None,
        date_max=None,
    ),
]


def build_one(spec: dict) -> None:
    name = spec["name"]
    out_p = OUT_DIR / f"t9_{name}_lean.parquet"
    if out_p.exists():
        print(f"Already cached: {out_p.name} ({out_p.stat().st_size/1e6:.1f} MB)", flush=True)
        return
    t0 = time.time()
    pf = pq.ParquetFile(spec["path"])
    names = pf.schema_arrow.names
    print(f"\n=== Building {name} from {spec['path'].name} (cols={names}) ===", flush=True)
    cc = spec["count_col"] if spec["count_col"] in names else None
    cols = ["date", "endpoint_id", "metric_value"] + ([cc] if cc else [])

    # Pass 1: aggregate weekly ranks to compute exact absence-penalized permanent rank
    # (for memory safety on 881 MB reddit_weekly_long, process per row-group keeping only top 6*K per week?
    # Better: filter metric_value > 0, compute compact integer-coded stats!)
    dmin = pd.Timestamp(spec["date_min"]) if spec["date_min"] else None
    dmax = pd.Timestamp(spec["date_max"]) if spec["date_max"] else None

    parts = []
    for rg in range(pf.num_row_groups):
        tab = pf.read_row_group(rg, columns=cols)
        df = tab.to_pandas()
        df["date"] = pd.to_datetime(df["date"])
        if dmin is not None:
            df = df[df["date"] >= dmin]
        if dmax is not None:
            df = df[df["date"] <= dmax]
        if len(df) == 0:
            continue
        df["metric_value"] = pd.to_numeric(df["metric_value"], errors="coerce")
        df = df.dropna(subset=["endpoint_id", "date", "metric_value"])
        df = df[df["metric_value"] > 0]
        if cc:
            df[cc] = pd.to_numeric(df[cc], errors="coerce").fillna(0.0)
        df["endpoint_id"] = df["endpoint_id"].astype(str)
        # Keep only rows that have reasonable chance to be in top 6*K? Wait — for safety compute full per-week top 25k/60k!
        cap = int(spec["K"] * 6)
        df = df.sort_values(["date", "metric_value"], ascending=[True, False])
        df = df.groupby("date", sort=False).head(cap)
        parts.append(df)

    full = pd.concat(parts, ignore_index=True)
    del parts
    gc.collect()
    # Deduplicate across row groups (just in case a week spanned row groups)
    agg_d = {"metric_value": "max"}
    if cc:
        agg_d[cc] = "max"
    full = full.groupby(["date", "endpoint_id"], as_index=False, sort=False).agg(agg_d)
    # Exact rank within week
    full["rk"] = full.groupby("date")["metric_value"].rank(method="first", ascending=False)
    # Keep top 5.5*K per week for exact permanent rank inside 4*K (far beyond boundary)
    dates = np.sort(full["date"].unique())
    T = len(dates)
    floors = full.groupby("date")["rk"].max().reindex(dates).fillna(0.0).to_numpy(dtype=float) + 1.0
    date_to_fl = dict(zip(dates, floors))
    full["fl"] = full["date"].map(date_to_fl)
    tot_fl = float(floors.sum())
    g = full.groupby("endpoint_id").agg(sum_rk=("rk", "sum"), sum_fl=("fl", "sum"))
    rperm = (g["sum_rk"] + (tot_fl - g["sum_fl"])) / float(T)
    N_keep = min(int(spec["K"] * spec["buffer_mult"]), len(rperm))
    keep = set(rperm.nsmallest(N_keep).index.tolist())
    # Also keep exact per-week global top-K floor? Note: cap = 6*K already includes all true ranks <= K!
    lean = full[full["endpoint_id"].isin(keep)].drop(columns=["fl", "rk"]).copy()
    if cc:
        lean = lean.rename(columns={cc: "item_count"})
    lean = lean.rename(columns={"endpoint_id": "entity_id"})
    lean = lean.sort_values(["date", "entity_id"]).reset_index(drop=True)
    lean.to_parquet(out_p, index=False)
    print(f"SAVED {out_p.name}: {lean.shape}, {T} wks ({str(pd.Timestamp(dates[0]).date())}..{str(pd.Timestamp(dates[-1]).date())}), "
          f"{lean['entity_id'].nunique()} entities, {out_p.stat().st_size/1e6:.1f} MB in {time.time()-t0:.1f}s", flush=True)
    del full, lean, g
    gc.collect()


def main():
    for s in SPECS:
        build_one(s)


if __name__ == "__main__":
    main()
