#!/usr/bin/env python3
"""POST HOC: tables_selection_lumpy.md from selection_<panel>.json and lumpy_year_<panel>.json."""
import json
from pathlib import Path
import numpy as np
HERE = Path(__file__).resolve().parent
NAME = {"facebook_a": "Facebook", "instagram_hm": "Instagram*", "reddit_comments_ext": "Comments", "reddit_submissions_long": "Submissions"}


def mm(v, f="{:.2f}"):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return "—" if not v else (f.format(np.median(v)) + f" [{f.format(min(v))}, {f.format(max(v))}]")


L = ["# POST HOC: look-ahead selection check and sudden share of big year moves", "",
     "## 1. Retention of big 13-week moves with a look-ahead-free universe (selection_check.py)", "",
     "Moves start at t >= t0 (stride 4). FULL = universe from the whole panel (as elsewhere); PRE = universe from weeks "
     "before t0 only. Slope of the change t -> t+13+L on the change t -> t+13 for own-scale |z| > 3 rises and falls, "
     "and for the middle 80% of moves. miss = share of big moves whose end point is absent (dropped). Worlds: median "
     "[min, max] over 3 seeds.", "",
     "| panel | t0, L | universe | series | rises kept | falls kept | rises − falls | middle 80% | miss rises / falls |",
     "|---|---|---|---|---|---|---|---|---|"]
for pn in NAME:
    p = HERE / f"selection_{pn}.json"
    if not p.exists():
        continue
    J = json.loads(p.read_text())
    for u in ("FULL", "PRE"):
        d = J["data"][u]
        L.append(f"| {NAME[pn]} | {J['t0']}, {J['L']} | {u} | **data** | {d['z_up']:.3f} | {d['z_down']:.3f} | "
                 f"**{d['z_up'] - d['z_down']:+.3f}** | {d['mid']:.3f} | {d['miss_up']:.3f} / {d['miss_down']:.3f} |")
        for wn, rows in J["worlds"].items():
            up = [r[u]["z_up"] for r in rows]; dn = [r[u]["z_down"] for r in rows]
            df = [r[u]["z_up"] - r[u]["z_down"] for r in rows]; mid = [r[u]["mid"] for r in rows]
            L.append(f"| {NAME[pn]} | {J['t0']}, {J['L']} | {u} | {wn} | {mm(up)} | {mm(dn)} | {mm(df, '{:+.2f}')} | {mm(mid)} | |")
L += ["", "## 2. Were the big year-scale moves sudden? (lumpy_year.py)", "",
      "Top 5% of |H-week change| within each permanent-rank band (H = 52; Instagram* 24), stride 4. Sudden share = the "
      "largest single 4-week step in the direction of the change, divided by the change (median over big moves; in "
      "brackets the share of big moves where one 4-week step carries at least half). median5 = centered 5-week running "
      "median (removes one- and two-week spikes). Worlds: median [min, max] over 3 seeds.", "",
      "| panel | series | sign | data | P4 | Jstar | W0 | Hstar | P4v | SV |", "|---|---|---|---|---|---|---|---|---|---|"]
for pn in NAME:
    p = HERE / f"lumpy_year_{pn}.json"
    if not p.exists():
        continue
    J = json.loads(p.read_text())
    for ser in ("median5", "raw"):
        for sg in ("rises", "falls"):
            d = J["data"][ser][sg]
            cells = []
            for wn in ("P4", "Jstar", "W0", "Hstar", "P4v", "SV"):
                rows = J["worlds"].get(wn, [])
                cells.append(mm([r[ser][sg]["median"] for r in rows]) + f" ({np.median([r[ser][sg]['frac_ge_half'] for r in rows]):.2f})" if rows else "—")
            L.append(f"| {NAME[pn]} | {ser} | {sg} | **{d['median']:.2f}** ({d['frac_ge_half']:.2f}; n {d['n']}) | " + " | ".join(cells) + " |")
L += ["", "## 3. Identification on the SV world (estimate_common, meta; 5 seeds 700..704)", "",
      "| panel | gap share median [min, max] | active |", "|---|---|---|"]
for pn in NAME:
    p = HERE / f"lumpy_year_{pn}.json"
    if not p.exists():
        continue
    J = json.loads(p.read_text())
    if "ident_SV" in J:
        g = [r["gap_share"] for r in J["ident_SV"]]
        L.append(f"| {NAME[pn]} | {np.median(g):.3f} [{min(g):.3f}, {max(g):.3f}] | {sum(r['active'] for r in J['ident_SV'])}/{len(g)} |")
(HERE / "tables_selection_lumpy.md").write_text("\n".join(L) + "\n")
print("\n".join(L))
