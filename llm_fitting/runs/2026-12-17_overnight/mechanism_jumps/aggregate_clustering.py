#!/usr/bin/env python3
"""POST HOC: tables_clustering.md from clustering_<panel>.json."""
import json
from pathlib import Path
import numpy as np
HERE = Path(__file__).resolve().parent
NAME = {"facebook_a": "Facebook", "instagram_hm": "Instagram*", "reddit_comments_ext": "Comments", "reddit_submissions_long": "Submissions"}
WS = ["P4", "Jstar", "W0", "Hstar", "Hc", "P4v", "SV"]
L = ["# POST HOC: does movement size cluster in time within outlets?", "",
     "rho(k): pooled correlation of rank-normal scores of |h-increment| (within window and permanent-rank band) "
     "for the same outlet k windows apart. near = first lag with a gap of at least 12 weeks; far = lags with a gap "
     "of at least 39 weeks. C = rho(near) - mean rho(far) (clustering in time); F = mean rho(far) (persistent part). "
     "Data: outlet bootstrap 5-95%. Worlds: median [min, max] over 3 seeds.", "",
     "| panel | h | quantity | data | " + " | ".join(WS) + " |", "|---|---|---|---|" + "---|" * len(WS)]
for pn in NAME:
    p = HERE / f"clustering_{pn}.json"
    if not p.exists():
        continue
    J = json.loads(p.read_text())
    for h, s in J["data"].items():
        for q in ("rho_near", "F", "C"):
            dv = f"{s[q]:.3f}"
            if q in ("C", "F") and f"{q}_boot90" in s:
                dv += f" [{s[q + '_boot90'][0]:.3f}, {s[q + '_boot90'][1]:.3f}]"
            cells = []
            for w in WS:
                v = [r[h][q] for r in J["worlds"].get(w, []) if h in r]
                cells.append(f"{np.median(v):.3f} [{min(v):.3f}, {max(v):.3f}]" if v else "—")
            L.append(f"| {NAME[pn]} | {h} | {q} | {dv} | " + " | ".join(cells) + " |")
(HERE / "tables_clustering.md").write_text("\n".join(L) + "\n")
print("\n".join(L))
