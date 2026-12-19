#!/usr/bin/env python3
"""Apply the PREDICTIONS.md decision rule to results_<panel>.json and score the predictions.

usage: python aggregate.py [--tag TAG]   -> summary<TAG>.json, tables<TAG>.md
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "reddit_comments_ext", "reddit_submissions_long", "instagram_hm"]
SHORT = {"facebook_a": "Facebook", "reddit_comments_ext": "Comments", "reddit_submissions_long": "Submissions",
         "instagram_hm": "Instagram*"}
WORLDS = ["P4", "Jstar", "W0", "Hstar", "A3"]
TAIL = {"reddit_submissions_long": {1: 4.28, 4: 4.24, 13: 3.57, 26: 2.95, 52: 2.34},
        "facebook_a": {1: 2.46, 4: 2.15, 13: 1.90, 26: 1.74, 52: 1.58},
        "reddit_comments_ext": {1: 2.33, 4: 2.28, 13: 2.25, 26: 2.15, 52: 1.98},
        "instagram_hm": {1: 1.99, 4: 1.88, 13: 1.79, 26: 1.71}}


def get(stat, h, d):
    if stat == "S0":
        return d.get("S0", np.nan)
    v = d.get(stat, {}).get(str(h), np.nan)
    return np.nan if v is None else float(v)


def world_summary(ev, stat, h):
    a = np.array([get(stat, h, e) for e in ev], float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return dict(med=np.nan, lo=np.nan, hi=np.nan, sd=np.nan, n=0)
    return dict(med=float(np.median(a)), lo=float(np.percentile(a, 5)), hi=float(np.percentile(a, 95)),
                sd=float(np.std(a, ddof=1)) if a.size > 1 else 0.0, n=int(a.size))


def classify(data_v, H, J):
    if not (np.isfinite(data_v) and np.isfinite(H["med"]) and np.isfinite(J["med"])):
        return dict(cls="n/a", pi=np.nan, power=False)
    gap = J["med"] - H["med"]
    power = abs(gap) >= 2.0 * max(H["sd"], J["sd"])
    pi = (data_v - H["med"]) / gap if gap != 0 else np.nan
    if not power:
        return dict(cls="no power", pi=pi, power=False)
    out_H = data_v < H["lo"] or data_v > H["hi"]
    out_J = data_v < J["lo"] or data_v > J["hi"]
    if pi >= 0.75 and out_H:
        cls = "J-like"
    elif pi <= 0.25 and out_J:
        cls = "H-like"
    else:
        cls = "between"
    return dict(cls=cls, pi=float(pi), power=True)


def fmt(v, nd=3):
    return "—" if (v is None or not np.isfinite(v)) else f"{v:.{nd}f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="")
    args = ap.parse_args()
    summ = {"panels": {}, "predictions": {}}
    lines = []
    for pn in PANELS:
        f = HERE / f"results_{pn}{args.tag}.json"
        if not f.exists():
            continue
        r = json.loads(f.read_text())
        ev = r.get("eval", {})
        if not all(w in ev for w in WORLDS):
            continue
        d = r["data"]
        s3h = 4 if pn == "instagram_hm" else 13
        prim = [("S1", 13), ("S2", 13), ("S3", s3h), ("S0", None)]
        ps = {"calibration": {k: r["calibration"][k] for k in ("sL_star", "H_flag", "lam_star", "J_flag")},
              "fit": r["fit"], "stats": {}, "verdict": None}
        # every statistic table
        allkeys = [("P0", h) for h in (1, 4, 13, 26, 52)] + [("S0", None)] + \
                  [("S1", h) for h in (4, 13, 26)] + [("S1_p4", h) for h in (4, 13, 26)] + \
                  [("S2", h) for h in (13, 26)] + [("S3", h) for h in (1, 4, 13, 26)] + [("S3_s", h) for h in (1, 4, 13, 26)]
        for stat, h in allkeys:
            dv = get(stat, h, d)
            if not np.isfinite(dv):
                continue
            key = f"{stat}|{h}" if h is not None else stat
            bkey = key if stat in ("P0", "S1", "S2", "S3") or stat == "S0" else None
            boot = r.get("data_boot", {}).get(bkey) if bkey else None
            ws = {w: world_summary(ev[w], stat, h) for w in WORLDS}
            ent = dict(data=dv, data_boot=boot, worlds=ws)
            if stat in ("S1", "S2", "S3", "S0"):
                ent["class"] = classify(dv, ws["Hstar"], ws["Jstar"])
            ps["stats"][key] = ent
        # panel verdict (S1, S2, S3 primary; S0 beside)
        cls = []
        for stat, h in prim[:3]:
            key = f"{stat}|{h}"
            c = ps["stats"].get(key, {}).get("class", {"cls": "n/a", "power": False})
            cls.append(c)
        powered = [c for c in cls if c.get("power")]
        nJ = sum(c["cls"] == "J-like" for c in powered)
        nH = sum(c["cls"] == "H-like" for c in powered)
        if len(powered) < 2:
            verdict = "undetermined"
        elif nJ >= 2 and nH == 0:
            verdict = "jumps"
        elif nH >= 2 and nJ == 0:
            verdict = "heterogeneity"
        else:
            verdict = "mixed"
        ps["verdict"] = verdict
        ps["primary"] = {f"{s}|{h}" if h else s: ps["stats"].get(f"{s}|{h}" if h else s, {}).get("class") for s, h in prim}
        # identification
        idr = r.get("ident", {})
        ps["ident"] = {w: dict(gap_share_med=float(np.median([x["gap_share"] for x in rows])),
                               gap_share_lo=float(np.min([x["gap_share"] for x in rows])),
                               gap_share_hi=float(np.max([x["gap_share"] for x in rows])),
                               active=int(sum(x["active"] for x in rows)), n=len(rows),
                               lam_c_med=float(np.median([x["lam_c"] for x in rows])),
                               sigma_L0_med=float(np.median([x["sigma_L0"] for x in rows])),
                               jump_c_med=float(np.median([x["jump_c"] for x in rows])))
                       for w, rows in idr.items() if rows}
        summ["panels"][pn] = ps

    # ---------------- prediction scoring ----------------
    P = summ["panels"]
    main3 = [p for p in ("facebook_a", "reddit_comments_ext", "reddit_submissions_long") if p in P]
    pr = {}
    if P:
        ok1 = []
        for pn, ps in P.items():
            for h, v in TAIL[pn].items():
                dv = ps["stats"].get(f"P0|{h}", {}).get("data", np.nan)
                ok1.append(abs(dv - v) <= 0.02 + 1e-9)
        pr["1_P0_reproduces_fig1C"] = dict(pass_=bool(all(ok1)), n=len(ok1))
        r2 = {}
        for pn, ps in P.items():
            hl = 26 if pn == "instagram_hm" else 52
            e = ps["stats"].get(f"P0|{hl}", {})
            p4m = e.get("worlds", {}).get("P4", {}).get("med", np.nan)
            r2[pn] = dict(P4=p4m, data=e.get("data", np.nan), below=bool(p4m < e.get("data", np.nan)),
                          le_1_40=bool(p4m <= 1.40) if pn != "instagram_hm" else None)
        pr["2_P4_underreproduces_long_ratio"] = dict(
            detail=r2, pass_=bool(all(v["below"] for v in r2.values()) and all(v["le_1_40"] for k, v in r2.items() if k != "instagram_hm")))
        r3 = {pn: ps["ident"].get("Hstar", {}).get("gap_share_med", np.nan) for pn, ps in P.items()}
        pr["3_gap_not_specific_Hstar_gt_0.20"] = dict(detail=r3, count=int(sum(v > 0.20 for v in r3.values())),
                                                      pass_=bool(sum(v > 0.20 for v in r3.values()) >= 3))
        r4 = {pn: dict(measured=ps["ident"].get("P4", {}).get("gap_share_med", np.nan),
                       planted=ps["fit"]["P4_planted_jump_share"]) for pn, ps in P.items()}
        pr["4_underrecovery_in_P4_worlds"] = dict(detail=r4, count=int(sum(v["measured"] < v["planted"] for v in r4.values())),
                                                  pass_=bool(sum(v["measured"] < v["planted"] for v in r4.values()) >= 3))
        r5 = {pn: dict(data=P[pn]["stats"]["S3|13"]["data"], P4_hi=P[pn]["stats"]["S3|13"]["worlds"]["P4"]["hi"]) for pn in main3}
        pr["5_S3_above_P4_band"] = dict(detail=r5, count=int(sum(v["data"] > v["P4_hi"] for v in r5.values())),
                                        pass_=bool(sum(v["data"] > v["P4_hi"] for v in r5.values()) >= 2))
        r6 = {pn: dict(data=P[pn]["stats"]["S1|13"]["data"], W0_hi=P[pn]["stats"]["S1|13"]["worlds"]["W0"]["hi"]) for pn in main3}
        pr["6_S1_above_W0_band"] = dict(detail=r6, count=int(sum(v["data"] > v["W0_hi"] for v in r6.values())),
                                        pass_=bool(sum(v["data"] > v["W0_hi"] for v in r6.values()) >= 2))
        r7 = {pn: dict(data=P[pn]["stats"]["S0"]["data"], Hstar=P[pn]["stats"]["S0"]["worlds"]["Hstar"]["med"]) for pn in main3}
        pr["7_S0_Hstar_flatter_than_data"] = dict(detail=r7, pass_=bool(all(v["Hstar"] > v["data"] for v in r7.values())))
        verd = {pn: P[pn]["verdict"] for pn in main3}
        cnt = {k: sum(v == k for v in verd.values()) for k in ("mixed", "heterogeneity", "jumps", "undetermined")}
        pr["8_overall"] = dict(detail=verd, counts=cnt,
                               outcome=("mixed" if cnt["mixed"] >= 2 else "heterogeneity" if cnt["heterogeneity"] >= 2
                                        else "jumps" if cnt["jumps"] >= 2 else "none>=2"))
        r9 = {pn: ps["calibration"]["H_flag"] for pn, ps in P.items()}
        pr["9_Hstar_unreachable_somewhere"] = dict(detail=r9, pass_=bool(any(v != "ok" for v in r9.values())))
    summ["predictions"] = pr

    # ---------------- tables ----------------
    L = lines
    L.append("## Calibration and fits\n")
    L.append("| panel | data mean log P0(13..52) | s_L* (H*) | λ* (J*) | P4 planted jump share | data gap share |")
    L.append("|---|---|---|---|---|---|")
    for pn, ps in P.items():
        r = json.loads((HERE / f"results_{pn}{args.tag}.json").read_text())
        c = ps["calibration"]
        L.append(f"| {SHORT[pn]} | {fmt(r['calib_target'])} | {fmt(c['sL_star'], 2)} ({c['H_flag']}) | "
                 f"{c['lam_star']:.5f} ({c['J_flag']}) | {fmt(ps['fit']['P4_planted_jump_share'])} | {fmt(ps['fit']['data_gap_share'])} |")
    L.append("\n## Statistics: data (bootstrap 5–95%) and world medians [5–95% over seeds]\n")
    for pn, ps in P.items():
        L.append(f"\n### {SHORT[pn]} — verdict: **{ps['verdict']}**\n")
        L.append("| statistic | data | P4 | J* | W0 | H* | A3 | π (H*→J*) | class |")
        L.append("|---|---|---|---|---|---|---|---|---|")
        for key, ent in ps["stats"].items():
            b = ent.get("data_boot")
            dtxt = fmt(ent["data"]) + (f" [{fmt(b['lo'])}, {fmt(b['hi'])}]" if b else "")
            cells = []
            for w in WORLDS:
                s = ent["worlds"][w]
                cells.append(f"{fmt(s['med'])} [{fmt(s['lo'])}, {fmt(s['hi'])}]")
            c = ent.get("class")
            ctxt = (fmt(c["pi"], 2), c["cls"]) if c else ("", "")
            L.append(f"| {key} | {dtxt} | " + " | ".join(cells) + f" | {ctxt[0]} | {ctxt[1]} |")
        L.append("\nIdentification (estimate_common meta on simulated panels; data gap share "
                 f"{fmt(ps['fit']['data_gap_share'])}, planted P4 share {fmt(ps['fit']['P4_planted_jump_share'])}, "
                 f"planted λc {ps['fit']['lam_c_P4']:.5f}):\n")
        L.append("| world | gap share median [min, max] | jumps active | λc median | σ_L0 median |")
        L.append("|---|---|---|---|---|")
        for w, s in ps["ident"].items():
            L.append(f"| {w} | {fmt(s['gap_share_med'])} [{fmt(s['gap_share_lo'])}, {fmt(s['gap_share_hi'])}] | "
                     f"{s['active']}/{s['n']} | {s['lam_c_med']:.5f} | {fmt(s['sigma_L0_med'], 4)} |")
    L.append("\n## Prediction scores\n")
    for k, v in pr.items():
        L.append(f"- **{k}**: " + json.dumps({kk: vv for kk, vv in v.items()}, default=lambda o: None)[:900])
    (HERE / f"tables{args.tag}.md").write_text("\n".join(L) + "\n")

    def _clean(o):
        if isinstance(o, dict):
            return {str(k): _clean(v) for k, v in o.items()}
        if isinstance(o, (list, tuple)):
            return [_clean(v) for v in o]
        if isinstance(o, (bool, np.bool_)):
            return bool(o)
        if isinstance(o, (float, np.floating)):
            return None if not math.isfinite(float(o)) else float(o)
        if isinstance(o, np.integer):
            return int(o)
        return o

    (HERE / f"summary{args.tag}.json").write_text(json.dumps(_clean(summ), indent=1))
    print("\n".join(L))


if __name__ == "__main__":
    main()
