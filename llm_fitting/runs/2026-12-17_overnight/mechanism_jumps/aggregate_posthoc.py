#!/usr/bin/env python3
"""Summaries of the POST HOC runs (posthoc_<panel>.json) beside the data: S3_s by h, S5 retention by sign,
S4 sign persistence, P0 and S1 for the one-trait worlds, extended calibration, identification."""
import json
from pathlib import Path
import numpy as np

HERE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]
W = ["P4", "Jstar", "W0", "Hstar", "A3", "Hc", "P4c", "P4v", "J2star", "H2star"]


def mb(rows, f):
    a = np.array([f(r) for r in rows], float)
    a = a[np.isfinite(a)]
    if not a.size:
        return "—"
    return f"{np.median(a):.3f} [{np.percentile(a, 5):.3f}, {np.percentile(a, 95):.3f}]"


def g(d, *ks):
    for k in ks:
        if not isinstance(d, dict) or k not in d or d[k] is None:
            return np.nan
        d = d[k]
    return d


L_ = []
summ = {}
for pn in PANELS:
    f = HERE / f"posthoc_{pn}.json"
    if not f.exists():
        continue
    ph = json.loads(f.read_text())
    pre = json.loads((HERE / f"results_{pn}.json").read_text())
    d = pre["data"]
    ev = ph.get("eval", {})
    L = "26" if pn == "instagram_hm" else "52"
    L_.append(f"\n### {pn}\n")
    c = ph.get("calibration_ext", {})
    L_.append(f"Extended calibration: J grid ext {c.get('J_ext')} -> lambda** {c.get('lam_2star')} ({c.get('J2_flag')}); "
              f"H grid ext {c.get('H_ext')} -> s_L** {c.get('sL_2star')} ({c.get('H2_flag')}); target {pre['calib_target']:.3f}\n")
    hs3 = [h for h in ("1", "4", "13", "26") if h in d["S3_s"]]
    L_.append("| world | " + " | ".join(f"S3_s({h})" for h in hs3) + " | P0(13) | P0(52/26) | S1(13) | S2(13) | "
              f"S5 up (L={L}) | S5 down | n_up/n_down | S4(13, lag2) |")
    L_.append("|---" * (len(hs3) + 8) + "|---|")
    hl = "26" if pn == "instagram_hm" else "52"
    ph_s5 = ph.get("data_S5", {}).get(L, {})
    row = ["**data**"] + [f"{d['S3_s'][h]:.3f}" for h in hs3] + [f"{d['P0']['13']:.3f}", f"{d['P0'][hl]:.3f}", f"{d['S1']['13']:.3f}",
          f"{d['S2']['13']:.3f}", f"{g(ph_s5, 'slope_big_up'):.3f}", f"{g(ph_s5, 'slope_big_down'):.3f}",
          f"{g(ph_s5, 'n_up') / max(g(ph_s5, 'n_down'), 1):.2f}", f"{g(ph, 'data_S4', '13|lag2'):.3f}"]
    L_.append("| " + " | ".join(row) + " |")
    for w in W:
        if w not in ev:
            continue
        rows = ev[w]
        cells = [mb(rows, lambda r, h=h: g(r, "S3_s", h)) for h in hs3]
        cells += [mb(rows, lambda r: g(r, "P0", "13")), mb(rows, lambda r: g(r, "P0", hl)), mb(rows, lambda r: g(r, "S1", "13")),
                  mb(rows, lambda r: g(r, "S2", "13")),
                  mb(rows, lambda r: g(r, "S5", L, "slope_big_up")), mb(rows, lambda r: g(r, "S5", L, "slope_big_down")),
                  mb(rows, lambda r: g(r, "S5", L, "n_up") / max(g(r, "S5", L, "n_down"), 1)),
                  mb(rows, lambda r: g(r, "S4", "13|lag2"))]
        L_.append(f"| {w} | " + " | ".join(cells) + " |")
    idr = ph.get("ident", {})
    if idr:
        L_.append("\nIdentification on post hoc worlds (gap share median [min, max], active):")
        for w, rows in idr.items():
            gs = [x["gap_share"] for x in rows]
            L_.append(f"- {w}: {np.median(gs):.3f} [{min(gs):.3f}, {max(gs):.3f}], active {sum(x['active'] for x in rows)}/{len(rows)}, "
                      f"lam_c median {np.median([x['lam_c'] for x in rows]):.5f}")
    L_.append(f"- data gap share {pre['fit']['data_gap_share']:.3f}; P4 planted share {pre['fit']['P4_planted_jump_share']:.3f}")
(HERE / "tables_posthoc.md").write_text("\n".join(L_) + "\n")
print("\n".join(L_))
