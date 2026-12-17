#!/usr/bin/env python3
"""Blind acquisition of Hacker News stories, 2018-12-03 .. 2022-12-26 (UTC), for the
prospective test registered in PROTOCOL_HN_PROSPECTIVE_2026-12-17.md.

Source: public Algolia HN Search API (search_by_date, tags=story). Fields kept:
objectID, url, points, num_comments, created_at_i.

Design (fixed in the protocol):
  - time windows start at 12 h; a window whose nbHits exceeds 1,000 is halved until it fits
    (minimum 15 min; a window that still overflows is logged as an integrity failure);
  - one page of up to 1,000 hits per window; a window passes when len(hits) == nbHits;
  - at most ~8,600 requests per hour overall (token spacing 0.42 s), 3 worker threads;
  - one gzipped JSON-lines file per calendar month (UTC), written atomically; months already
    complete are skipped on restart;
  - the script prints COUNTS ONLY (windows, requests, hits, failures, elapsed). It never prints a
    hostname, URL, title or score.

Usage:
  python3 -I hn_download.py OUT_DIR [--months 2018-12,2019-01]   (default: every month in range)
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

API = "https://hn.algolia.com/api/v1/search_by_date"
START = int(datetime(2018, 12, 3, tzinfo=timezone.utc).timestamp())
END = int(datetime(2022, 12, 26, tzinfo=timezone.utc).timestamp())
FIELDS = "objectID,url,points,num_comments,created_at_i"
WIN0 = 12 * 3600
MIN_WIN = 15 * 60
SPACING = 0.42
UA = "rank-diffusion-research-download/1.0 (academic research; contact via repository)"

_lock = threading.Lock()
_next_slot = [0.0]
_n_req = [0]


def _throttle():
    with _lock:
        now = time.monotonic()
        slot = max(now, _next_slot[0])
        _next_slot[0] = slot + SPACING
        _n_req[0] += 1
    delay = slot - time.monotonic()
    if delay > 0:
        time.sleep(delay)


def _query(lo: int, hi: int) -> dict:
    params = {
        "tags": "story",
        "numericFilters": f"created_at_i>={lo},created_at_i<{hi}",
        "hitsPerPage": "1000",
        "page": "0",
        "attributesToRetrieve": FIELDS,
        "attributesToHighlight": "none",
    }
    url = API + "?" + urllib.parse.urlencode(params)
    for attempt in range(8):
        _throttle()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.loads(r.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as e:  # noqa: PERF203
            wait = min(120.0, 2.0 * (2 ** attempt))
            sys.stderr.write(f"  retry {attempt + 1} after {type(e).__name__}; sleeping {wait:.0f}s\n")
            time.sleep(wait)
    raise RuntimeError("query failed after 8 attempts")


def _fetch_window(lo: int, hi: int, out: list, fails: list):
    d = _query(lo, hi)
    nb = int(d.get("nbHits", -1))
    hits = d.get("hits", [])
    if nb > 1000:
        if hi - lo <= MIN_WIN:
            fails.append(dict(lo=lo, hi=hi, nbHits=nb, n=len(hits), why="overflow_at_min_window"))
            out.append(dict(lo=lo, hi=hi, nbHits=nb, n=len(hits), hits=hits))
            return
        mid = lo + (hi - lo) // 2
        _fetch_window(lo, mid, out, fails)
        _fetch_window(mid, hi, out, fails)
        return
    keep = [{k: h.get(k) for k in ("objectID", "url", "points", "num_comments", "created_at_i")} for h in hits]
    if len(keep) != nb:
        fails.append(dict(lo=lo, hi=hi, nbHits=nb, n=len(keep), why="count_mismatch"))
    out.append(dict(lo=lo, hi=hi, nbHits=nb, n=len(keep), hits=keep))


def _month_bounds(y: int, m: int) -> tuple[int, int]:
    a = int(datetime(y, m, 1, tzinfo=timezone.utc).timestamp())
    b = int(datetime(y + (m == 12), 1 if m == 12 else m + 1, 1, tzinfo=timezone.utc).timestamp())
    return max(a, START), min(b, END)


def _all_months() -> list[tuple[int, int]]:
    out, y, m = [], 2018, 12
    while (y, m) <= (2022, 12):
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def do_month(out_dir: str, y: int, m: int) -> dict:
    tag = f"{y:04d}-{m:02d}"
    path = os.path.join(out_dir, f"hn_stories_{tag}.jsonl.gz")
    done_marker = path + ".done.json"
    if os.path.exists(done_marker):
        return json.load(open(done_marker))
    a, b = _month_bounds(y, m)
    wins, fails = [], []
    t = a
    while t < b:
        _fetch_window(t, min(t + WIN0, b), wins, fails)
        t += WIN0
    wins.sort(key=lambda w: w["lo"])
    tmp = path + ".tmp"
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        for w in wins:
            f.write(json.dumps(w, separators=(",", ":")) + "\n")
    os.replace(tmp, path)
    summ = dict(month=tag, lo=a, hi=b, windows=len(wins), hits=int(sum(w["n"] for w in wins)),
                nbHits=int(sum(w["nbHits"] for w in wins)), failures=fails)
    with open(done_marker, "w") as f:
        json.dump(summ, f)
    return summ


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir")
    ap.add_argument("--months", default="")
    ap.add_argument("--workers", type=int, default=3)
    a = ap.parse_args()
    os.makedirs(a.out_dir, exist_ok=True)
    months = _all_months()
    if a.months:
        want = set(a.months.split(","))
        months = [(y, m) for (y, m) in months if f"{y:04d}-{m:02d}" in want]
    t0 = time.time()
    print(f"window {START}..{END} months={len(months)} workers={a.workers}", flush=True)
    tot_hits, tot_fail = 0, 0
    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        futs = {ex.submit(do_month, a.out_dir, y, m): (y, m) for (y, m) in months}
        for fu in futs:
            s = fu.result()
            tot_hits += s["hits"]
            tot_fail += len(s["failures"])
            print(f"{s['month']}: windows={s['windows']} hits={s['hits']} failures={len(s['failures'])} "
                  f"requests_so_far={_n_req[0]} elapsed={time.time() - t0:.0f}s", flush=True)
    print(f"DONE months={len(months)} hits={tot_hits} failures={tot_fail} requests={_n_req[0]} "
          f"elapsed={time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
