#!/usr/bin/env python3
"""POST HOC tables: the shape of big moves (shape_posthoc_data.json, shape_worlds_<panel>.json) and the
jump-robust decomposition (bns_<panel>.json), data against world medians [min, max] over seeds.
Writes tables_shape.md and summary_shape.json."""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]
NAME = {"facebook_a": "Facebook", "instagram_hm": "Instagram*", "reddit_comments_ext": "Comments",
        "reddit_submissions_long": "Submissions"}
WS = ["P4", "Jstar", "W0", "Hstar", "P4v", "SV"]
WB = ["P4", "Jstar", "W0", "Hstar", "P4v", "SV"]


def g(d, *ks):
    for k in ks:
        if isinstance(d, list):
            try:
                d = d[int(k)]
            except (ValueError, IndexError):
                return np.nan
            continue
        if not isinstance(d, dict) or k not in d or d[k] is None:
            return np.nan
        d = d[k]
    try:
        return float(d)
    except (TypeError, ValueError):
        return np.nan


def mm(vals, fmt="{:.3f}"):
    a = np.array(vals, float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return "—"
    if a.size == 1:
        return fmt.format(a[0])
    return f"{fmt.format(np.median(a))} [{fmt.format(a.min())}, {fmt.format(a.max())}]"


def load_worlds(pn):
    W = {}
    sw = HERE / f"shape_worlds_{pn}.json"
    if sw.exists():
        W.update(json.loads(sw.read_text())["worlds"])
    sv = HERE / f"sv_shape_{pn}.json"
    if sv.exists():
        W.update(json.loads(sv.read_text())["worlds"])
    return W


def main():
    data = json.loads((HERE / "shape_posthoc_data.json").read_text())
    L = []
    summ = {}
    # A: retention
    L.append("## A. Retention of big moves (slope of the change t→t+h+L on the change t→t+h)\n")
    L.append("Weekly levels and 13-week means; big = own-scale |z| > 3 (S5's z) or the pooled top/bottom tenth. "
             "World cells: median [min, max] over 5 seeds (seeds 300–304).\n")
    for pn in PANELS:
        W = load_worlds(pn)
        d = data[pn]["A_retention"]
        keys = [k for k in d]
        L.append(f"\n### {NAME[pn]}\n")
        L.append("| series | stat | data | " + " | ".join(WS) + " |")
        L.append("|---|---|---|" + "---|" * len(WS))
        for k in keys:
            for st, lab in (("z_up", "|z|>3 rises"), ("z_down", "|z|>3 falls"), ("dec_up", "top tenth"), ("dec_down", "bottom tenth"), ("mid", "middle 80%")):
                cells = [mm([g(r, "A_retention", k, st) for r in W.get(w, [])]) for w in WS]
                L.append(f"| {k} | {lab} | {g(d, k, st):.3f} | " + " | ".join(cells) + " |")
        summ.setdefault(pn, {})["A"] = {k: {st: g(d, k, st) for st in ("z_up", "z_down", "dec_up", "dec_down", "mid")} for k in keys}
    # B: event study
    L.append("\n## B. Event study: fresh big 4-week moves (|z| > 4, none above 2.5 in the 26 weeks before)\n")
    L.append("Median path of the band-week-demeaned level, as a share of the move, at weeks after the start; "
             "'kept' = share of events still holding at least half the move 52 weeks on; rate per 1,000 entity-weeks.\n")
    L.append("| panel | world | sign | n | rate | +8 | +13 | +26 | +52 | kept ≥ ½ at 52 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for pn in PANELS:
        if pn == "instagram_hm":
            continue
        W = load_worlds(pn)
        for wn in ["data"] + WS:
            rows = [data[pn]] if wn == "data" else W.get(wn, [])
            for sg in ("up", "down"):
                n = [g(r, "B_event_study", sg, "n") for r in rows]
                rate = [g(r, "B_event_study", "events_per_1000_entity_weeks", sg) for r in rows]
                at = {k: [g(r, "B_event_study", sg, "median_at", k) for r in rows] for k in ("8", "13", "26", "52")}
                kept = [g(r, "B_event_study", sg, "frac_kept_half_52") for r in rows]
                L.append(f"| {NAME[pn]} | {wn} | {sg} | {mm(n, '{:.0f}')} | {mm(rate)} | {mm(at['8'], '{:.2f}')} | "
                         f"{mm(at['13'], '{:.2f}')} | {mm(at['26'], '{:.2f}')} | {mm(at['52'], '{:.2f}')} | {mm(kept, '{:.2f}')} |")
            if wn == "data":
                summ[pn]["B"] = data[pn]["B_event_study"]
    # B13: 13-week event study
    L.append("\n## B13. Event study: fresh 13-week moves (|z| > 3, none above 2.5 in the 13-week windows starting 26 to 13 weeks before)\n")
    L.append("Median path as a share of the move at weeks after the start (the move ends at +13); 'kept' = share of events holding at least half the move at +65.\n")
    L.append("| panel | world | sign | n | rate | +26 | +39 | +52 | +65 | kept ≥ ½ at 65 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for pn in ("reddit_comments_ext", "reddit_submissions_long"):
        W = load_worlds(pn)
        for wn in ["data"] + WS:
            rows = [data[pn]] if wn == "data" else W.get(wn, [])
            for sg in ("up", "down"):
                n = [g(r, "B13_event_study", sg, "n") for r in rows]
                rate = [g(r, "B13_event_study", "events_per_1000_entity_weeks", sg) for r in rows]
                at = {k: [g(r, "B13_event_study", sg, "median_at", k) for r in rows] for k in ("26", "39", "52", "65")}
                kept = [g(r, "B13_event_study", sg, "frac_kept_half_52") for r in rows]
                L.append(f"| {NAME[pn]} | {wn} | {sg} | {mm(n, '{:.0f}')} | {mm(rate)} | {mm(at['26'], '{:.2f}')} | "
                         f"{mm(at['39'], '{:.2f}')} | {mm(at['52'], '{:.2f}')} | {mm(at['65'], '{:.2f}')} | {mm(kept, '{:.2f}')} |")
    # G: smoothed P0
    L.append("\n## G. The Fig. 1C ratio on smoothed levels (longest horizon; 13-week trailing means; centered 5-week running median)\n")
    L.append("| panel | h | series | data | " + " | ".join(WS) + " |")
    L.append("|---|---|---|---|" + "---|" * len(WS))
    for pn in PANELS:
        W = load_worlds(pn)
        hl = "26" if pn == "instagram_hm" else "52"
        for nm in ("raw", "mean13", "median5"):
            k = f"{nm}|{hl}"
            cells = [mm([g(r, "G_smoothed_p0", k) for r in W.get(w, [])]) for w in WS]
            L.append(f"| {NAME[pn]} | {hl} | {nm} | {g(data[pn], 'G_smoothed_p0', k):.3f} | " + " | ".join(cells) + " |")
    # C: thirds
    L.append("\n## C. Permanent-rank thirds (data; P4 median [min, max] over 5 seeds)\n")
    L.append("| panel | third | P0 short | P0 long | S1(13) | ret. rises | ret. falls | P4 P0 long | P4 S1(13) | P4 ret. rises | P4 ret. falls |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for pn in PANELS:
        W = load_worlds(pn)
        c = data[pn]["C_thirds"]
        long_h = "52" if pn != "instagram_hm" else "26"
        rk = [k for k in c["head_third"] if k.startswith("ret|")]
        rk = rk[0] if rk else None
        for th in ("head_third", "middle_third", "bottom_third"):
            cc = c[th]
            p4 = W.get("P4", [])
            L.append(f"| {NAME[pn]} | {th.split('_')[0]} | {g(cc, 'P0|13'):.3f} | {g(cc, 'P0|' + long_h):.3f} | {g(cc, 'S1|13'):.3f} | "
                     f"{g(cc, rk, 'up'):.3f} | {g(cc, rk, 'down'):.3f} | "
                     f"{mm([g(r, 'C_thirds', th, 'P0|' + long_h) for r in p4])} | {mm([g(r, 'C_thirds', th, 'S1|13') for r in p4])} | "
                     f"{mm([g(r, 'C_thirds', th, rk, 'up') for r in p4])} | {mm([g(r, 'C_thirds', th, rk, 'down') for r in p4])} |")
    # D/E
    L.append("\n## D/E. Absence within 4 weeks of the low point of big 13-week moves; calendar concentration\n")
    L.append("| panel | world | falls: absent near low | rises: absent near low | all moves | falls: share in top 2% weeks | rises: share in top 2% weeks |")
    L.append("|---|---|---|---|---|---|---|")
    for pn in PANELS:
        W = load_worlds(pn)
        for wn in ["data", "P4"]:
            rows = [data[pn]] if wn == "data" else W.get(wn, [])
            L.append(f"| {NAME[pn]} | {wn} | {mm([g(r, 'D_E_absence_calendar', 'down', 'frac_absent_near_low') for r in rows])} | "
                     f"{mm([g(r, 'D_E_absence_calendar', 'up', 'frac_absent_near_low') for r in rows])} | "
                     f"{mm([g(r, 'D_E_absence_calendar', 'all', 'frac_absent_near_low') for r in rows])} | "
                     f"{mm([g(r, 'D_E_absence_calendar', 'down', 'share_in_top2pct_weeks') for r in rows])} | "
                     f"{mm([g(r, 'D_E_absence_calendar', 'up', 'share_in_top2pct_weeks') for r in rows])} |")
    # F: BNS
    L.append("\n## F. Jump-robust decomposition (realized vs bipower variation, outlet by outlet)\n")
    L.append("RJ = 1 − BV/RV (median over outlets; negative values come from the mean reversion of the passing "
             "swing and noise, which the worlds share); 'big' = share of variance in moves beyond 4 local sigmas "
             "(pooled), split by sign; signed = (RS+ − RS−)/RV pooled. World cells: median [min, max] over 5 seeds.\n")
    L.append("| panel | h | stat | data | " + " | ".join(WB) + " |")
    L.append("|---|---|---|---|" + "---|" * len(WB))
    for pn in PANELS:
        f = HERE / f"bns_{pn}.json"
        if not f.exists():
            continue
        B = json.loads(f.read_text())
        W = B.get("worlds", {})
        summ.setdefault(pn, {})["F"] = {"data": B["data"], "sv_calibration": B.get("sv_calibration")}
        for h in B["data"]:
            for st, lab in (("RJ_median", "RJ median"), ("big_share_pooled", "big share"), ("big_up_share", "big up"),
                            ("big_down_share", "big down"), ("signed_pooled", "signed")):
                cells = [mm([g(r, "bns", h, st) for r in W.get(w, [])]) for w in WB]
                L.append(f"| {NAME[pn]} | {h} | {lab} | {g(B['data'], h, st):.3f} | " + " | ".join(cells) + " |")
        if B.get("sv_calibration"):
            c = B["sv_calibration"]
            L.append(f"| {NAME[pn]} | — | SV calibration | s_a* = {c['s_a_star']:.2f} ({c['flag']}), φ = {c['phi']} | " + " | ".join([""] * len(WB)) + " |")
        if "SV" in W:
            sv = W["SV"]
            L.append(f"\nSV world ({NAME[pn]}): P0(13) {mm([g(r, 'stats', 'P0', '13') for r in sv])}, "
                     f"P0(52) {mm([g(r, 'stats', 'P0', '52') for r in sv])}, S1(13) {mm([g(r, 'stats', 'S1', '13') for r in sv])}, "
                     f"S2(13) {mm([g(r, 'stats', 'S2', '13') for r in sv])}, S3_s(13) {mm([g(r, 'stats', 'S3_s', '13') for r in sv])}, "
                     f"retention L=52 rises {mm([g(r, 'S5', '52', 'slope_big_up') for r in sv])} falls {mm([g(r, 'S5', '52', 'slope_big_down') for r in sv])}\n")
    txt = "# POST HOC shape-of-moves and jump-robust tables (exploratory; not in PREDICTIONS.md)\n\n" + "\n".join(L) + "\n"
    (HERE / "tables_shape.md").write_text(txt)
    (HERE / "summary_shape.json").write_text(json.dumps(summ, indent=1, default=float))
    print(txt)


if __name__ == "__main__":
    main()
