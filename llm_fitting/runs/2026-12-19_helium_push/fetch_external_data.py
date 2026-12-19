#!/usr/bin/env python3
"""Fetch pre-registered weekly panels in ~8 compact array-packed SQL queries!

ClickHouse Playground `demo` limits:
  - 60 SELECT queries / hour
  - 10,000 rows / query
  - 10 MB / query
  - 60s execution / query

By packing each entity's weekly values into a compact array (1 row per entity,
ordered DESC by total activity, split into 52-week chunks so each response is ~1.5 MB),
we retrieve ALL 8,000+ top entities x 208-212 weeks in ONLY ~8-12 queries total!

Strictly adheres to PROTOCOL_EXTERNAL_PLATFORMS.md (SHA-256 frozen before execution).
Zero contact with any sealed/reserved dataset (no Reddit 2023-24, Wikipedia, or YouTube).
"""
from __future__ import annotations

import io
import json
import subprocess
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

OUT_DIR = Path(__file__).resolve().parent / "data"
OUT_DIR.mkdir(parents=True, exist_ok=True)
ENDPOINT = "https://sql-clickhouse.clickhouse.com:8443/?user=demo&max_execution_time=58"


def ch_query(sql: str, timeout: int = 75) -> bytes:
    t0 = time.time()
    proc = subprocess.run(
        ["curl", "-sS", "--http1.1", "--fail-with-body",
         "--max-time", str(timeout), ENDPOINT, "--data-binary", sql],
        capture_output=True,
        text=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace")[:300]
        body = proc.stdout.decode("utf-8", errors="replace")[:300]
        raise RuntimeError(f"CH failed (rc={proc.returncode}): {err} | {body}")
    if proc.stdout[:6] == b"Code: ":
        raise RuntimeError(f"CH error: {proc.stdout[:400].decode('utf-8', errors='replace')}")
    print(f"  -> {len(proc.stdout)/1e6:.2f} MB in {time.time()-t0:.1f}s", flush=True)
    return proc.stdout


def monday_weeks(start: str, end_excl: str) -> list[str]:
    d0 = date.fromisoformat(start)
    d1 = date.fromisoformat(end_excl)
    out = []
    cur = d0
    while cur < d1:
        out.append(cur.isoformat())
        cur += timedelta(days=7)
    return out


def fetch_stackoverflow() -> None:
    out_path = OUT_DIR / "stackoverflow_tags_weekly.parquet"
    if out_path.exists():
        print(f"Already exists: {out_path}")
        return
    # 212 complete weeks: 2018-12-03 .. 2022-12-25 (split into 4 compact ~53-week chunks -> 4 queries total!)
    weeks = monday_weeks("2018-12-03", "2022-12-26")
    chunks = [
        ("2018-12-03", "2019-12-09"),  # 53w
        ("2019-12-09", "2020-12-14"),  # 53w
        ("2020-12-14", "2021-12-20"),  # 53w
        ("2021-12-20", "2022-12-26"),  # 53w
    ]
    print("Fetching Stack Overflow Tags (4 array-packed queries, top 8,000 tags/yr)...", flush=True)
    # 1. Use arrayMap over sparse (week_offset, views, cnt) tuples -> tiny payload!
    rows_out = []
    for d0, d1 in chunks:
        print(f"  SO {d0} .. {d1} ...", flush=True)
        sql = f"""
        SELECT
            tag,
            groupArray((toUInt8(dateDiff('week', toDate('{d0}'), wk)), toUInt64(v), toUInt32(c))) AS pts
        FROM (
            SELECT
                toMonday(CreationDate) AS wk,
                tag,
                sum(ViewCount) AS v,
                count() AS c
            FROM (
                SELECT
                    CreationDate,
                    ViewCount,
                    arrayJoin(extractAll(lower(Tags), '[a-z0-9#+.-]+')) AS tag
                FROM stackoverflow.posts
                WHERE PostTypeId = 'Question'
                  AND CreationDate >= '{d0}'
                  AND CreationDate < '{d1}'
            )
            GROUP BY wk, tag
        )
        GROUP BY tag
        ORDER BY sum(v) DESC
        LIMIT 8000
        FORMAT JSONEachRow
        """
        raw = ch_query(sql)
        base_d = date.fromisoformat(d0)
        for line in raw.splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            tag = obj["tag"]
            for wo, v, c in obj["pts"]:
                dt = (base_d + timedelta(days=7 * int(wo))).isoformat()
                rows_out.append((dt, tag, float(v), float(c)))
    df = pd.DataFrame(rows_out, columns=["date", "entity_id", "metric_value", "item_count"])
    df["date"] = pd.to_datetime(df["date"])
    df["entity_id"] = df["entity_id"].astype(str)
    df = df.groupby(["date", "entity_id"], as_index=False).sum()
    df = df.sort_values(["date", "entity_id"]).reset_index(drop=True)
    df.to_parquet(out_path, index=False)
    print(f"SAVED {out_path}: {df.shape}, {df['date'].nunique()} weeks, {df['entity_id'].nunique()} tags, {out_path.stat().st_size/1e6:.2f} MB", flush=True)


def fetch_github() -> None:
    out_path = OUT_DIR / "github_activity_weekly.parquet"
    if out_path.exists():
        print(f"Already exists: {out_path}")
        return
    # 208 complete weeks: 2019-01-07 .. 2022-12-25 (4 compact 52-week chunks -> 4 queries total!)
    # Note: K=2,000 for github_stars, K=3,500 for github_activity -> top 8,000/yr covers >2x-4x K!
    chunks = [
        ("2019-01-07", "2020-01-06"),
        ("2020-01-06", "2021-01-04"),
        ("2021-01-04", "2022-01-03"),
        ("2022-01-03", "2022-12-26"),
    ]
    print("Fetching GitHub Activity + Stars (8 compact array-packed queries: 2x half-batches/yr or 4x 1-yr)...", flush=True)
    rows_out = []
    # Split each year into TWO 26-week chunks (8 queries total) so payload stays well under 10 MB!
    half_chunks = []
    for d0, d1 in chunks:
        dm = (date.fromisoformat(d0) + timedelta(days=7 * 26)).isoformat()
        half_chunks.append((d0, dm))
        half_chunks.append((dm, d1))
    for d0, d1 in half_chunks:
        print(f"  GH {d0} .. {d1} ...", flush=True)
        sql = f"""
        SELECT
            repo_name,
            groupArray((toUInt8(dateDiff('week', toDate('{d0}'), wk)), toUInt32(tot), toUInt32(st))) AS pts
        FROM (
            SELECT
                toMonday(created_at) AS wk,
                repo_name,
                sum(count) AS tot,
                sumIf(count, event_type = 'WatchEvent') AS st
            FROM github.repo_events_per_day
            WHERE event_type IN ('WatchEvent', 'ForkEvent', 'IssuesEvent', 'IssueCommentEvent')
              AND created_at >= '{d0}'
              AND created_at < '{d1}'
            GROUP BY wk, repo_name
            HAVING tot >= 5
        )
        GROUP BY repo_name
        ORDER BY sum(tot) DESC
        LIMIT 8500
        FORMAT JSONEachRow
        """
        raw = ch_query(sql)
        base_d = date.fromisoformat(d0)
        for line in raw.splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            repo = obj["repo_name"]
            for wo, tot, st in obj["pts"]:
                dt = (base_d + timedelta(days=7 * int(wo))).isoformat()
                rows_out.append((dt, repo, float(tot), float(st)))
    df = pd.DataFrame(rows_out, columns=["date", "entity_id", "metric_value", "stars"])
    df["date"] = pd.to_datetime(df["date"])
    df["entity_id"] = df["entity_id"].astype(str)
    df = df.groupby(["date", "entity_id"], as_index=False).sum()
    df = df.sort_values(["date", "entity_id"]).reset_index(drop=True)
    df.to_parquet(out_path, index=False)
    print(f"SAVED {out_path}: {df.shape}, {df['date'].nunique()} weeks, {df['entity_id'].nunique()} repos, {out_path.stat().st_size/1e6:.2f} MB", flush=True)


if __name__ == "__main__":
    which = sys.argv[1:] or ["stackoverflow", "github"]
    if "stackoverflow" in which:
        fetch_stackoverflow()
    if "github" in which:
        fetch_github()
