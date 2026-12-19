#!/usr/bin/env python3
"""POST HOC arithmetic on pre-registered outputs: split log P0(h) into a within-outlet part, log S1(h),
and a between-outlet part, log P0(h) - log S1(h), for the data and each world's 20-seed median; then the
data's excess over P4 in each part. (S1 standardizes each increment by its outlet's own leave-out scale.)"""
import json, math
from pathlib import Path
import numpy as np
HERE = Path(__file__).resolve().parent
rows = []
out = {}
for pn in ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]:
    f = HERE / f"results_{pn}.json"
    if not f.exists():
        continue
    r = json.loads(f.read_text())
    d, ev = r["data"], r["eval"]
    out[pn] = {}
    for h in ("4", "13", "26"):
        if d["S1"].get(h) is None or d["P0"].get(h) is None:
            continue
        o = {"data": dict(within=math.log(d["S1"][h]), between=math.log(d["P0"][h]) - math.log(d["S1"][h]))}
        for w in ("P4", "W0", "Jstar", "Hstar", "A3"):
            p0 = np.nanmedian([e["P0"].get(h, np.nan) for e in ev[w]])
            s1 = np.nanmedian([e["S1"].get(h, np.nan) for e in ev[w]])
            o[w] = dict(within=math.log(s1), between=math.log(p0) - math.log(s1))
        ex_w = o["data"]["within"] - o["P4"]["within"]
        ex_b = o["data"]["between"] - o["P4"]["between"]
        o["excess_over_P4"] = dict(within=ex_w, between=ex_b, within_share=ex_w / (ex_w + ex_b) if (ex_w + ex_b) else float("nan"))
        out[pn][h] = o
        rows.append(f"| {pn} | {h} | {d['P0'][h]:.3f} | {d['S1'][h]:.3f} | {math.exp(o['data']['between']):.3f} | "
                    f"{math.exp(o['P4']['within']):.3f} / {math.exp(o['P4']['between']):.3f} | "
                    f"{math.exp(o['Hstar']['within']):.3f} / {math.exp(o['Hstar']['between']):.3f} | "
                    f"{ex_w:+.3f} | {ex_b:+.3f} | {o['excess_over_P4']['within_share']:.2f} |")
hdr = ("| panel | h | data P0 | data S1 (within) | data P0/S1 (between) | P4 within / between | H* within / between | "
       "data − P4, within (log) | data − P4, between (log) | within share of excess |\n|---|---|---|---|---|---|---|---|---|---|")
txt = hdr + "\n" + "\n".join(rows)
print(txt)
(HERE / "decompose.md").write_text(txt + "\n")
(HERE / "decompose.json").write_text(json.dumps(out, indent=1))
