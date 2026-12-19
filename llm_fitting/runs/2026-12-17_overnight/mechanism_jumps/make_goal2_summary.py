#!/usr/bin/env python3
"""goal2_summary.json: machine-readable headline numbers of Goal 2 (registered and post hoc), read from the
result files in this folder. Registered = PREDICTIONS.md; everything under "posthoc" is exploratory."""
import json
from pathlib import Path
import numpy as np
HERE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return None if not v else float(np.median(v))


S = json.loads((HERE / "summary.json").read_text())
out = {"label": "Goal 2 (fork B, 2026-12-17): rare lasting jumps vs persistent between-outlet heterogeneity",
       "data": "development panels only: " + ", ".join(PANELS),
       "registered": {"predictions": S["predictions"], "panels": {}}, "posthoc": {}}
for pn in PANELS:
    p = S["panels"][pn]
    st = p["stats"]
    hl = "26" if pn == "instagram_hm" else "52"
    out["registered"]["panels"][pn] = dict(
        verdict=p["verdict"], primary=p["primary"], calibration=p["calibration"], ident=p["ident"],
        P0_longest={"h": int(hl), "data": st[f"P0|{hl}"]["data"], **{w: st[f"P0|{hl}"]["worlds"][w]["med"] for w in st[f"P0|{hl}"]["worlds"]}},
        S1_13={"data": st["S1|13"]["data"], **{w: st["S1|13"]["worlds"][w]["med"] for w in st["S1|13"]["worlds"]}})
    ph = {}
    P = json.loads((HERE / f"posthoc_{pn}.json").read_text())
    W0 = st[f"P0|{hl}"]["worlds"]["W0"]["med"]
    dat = st[f"P0|{hl}"]["data"]
    ph["one_trait_worlds"] = {}
    for w in ("Hc", "P4c", "P4v"):
        rows = P["eval"].get(w, [])
        p0 = med([r["P0"].get(hl) for r in rows])
        ph["one_trait_worlds"][w] = dict(P0_longest=p0, share_of_excess_over_W0=(p0 - W0) / (dat - W0) if p0 else None,
                                         S1_13=med([r["S1"].get("13") for r in rows]),
                                         S3s_13=med([(r["S3_s"] or {}).get("13", (r["S3_s"] or {}).get("4")) for r in rows]),
                                         gap_share=med([r["gap_share"] for r in P["ident"].get(w, [])]),
                                         active=sum(r["active"] for r in P["ident"].get(w, [])))
    ph["P4_share_of_excess_over_W0"] = (st[f"P0|{hl}"]["worlds"]["P4"]["med"] - W0) / (dat - W0)
    D = json.loads((HERE / "decompose.json").read_text())[pn]
    ph["decomposition_excess_over_P4"] = {h: D[h]["excess_over_P4"] for h in D}
    J = json.loads((HERE / f"lumpy_year_{pn}.json").read_text())
    ph["sudden_share_big_year_moves_median5"] = {"H": J["H"], "data": {s: J["data"]["median5"][s]["median"] for s in ("rises", "falls")},
                                                 **{w: {s: med([r["median5"][s]["median"] for r in rows]) for s in ("rises", "falls")}
                                                    for w, rows in J["worlds"].items()}}
    if "ident_SV" in J:
        ph["ident_SV"] = dict(gap_share=med([r["gap_share"] for r in J["ident_SV"]]), active=sum(r["active"] for r in J["ident_SV"]))
    Sel = json.loads((HERE / f"selection_{pn}.json").read_text())
    ph["retention_by_sign_lookahead_check"] = {"t0": Sel["t0"], "L": Sel["L"], "data": Sel["data"],
                                               **{w: {u: {k: med([r[u][k] for r in rows]) for k in ("z_up", "z_down", "mid")} for u in ("FULL", "PRE")}
                                                  for w, rows in Sel["worlds"].items()}}
    C = json.loads((HERE / f"clustering_{pn}.json").read_text())
    ph["movement_size_clustering"] = {h: {"data": {k: C["data"][h][k] for k in ("C", "F", "C_boot90", "F_boot90") if k in C["data"][h]},
                                          **{w: {"C": med([r[h]["C"] for r in rows if h in r]), "F": med([r[h]["F"] for r in rows if h in r])}
                                             for w, rows in C["worlds"].items()}} for h in C["data"]}
    out["posthoc"][pn] = ph
(HERE / "goal2_summary.json").write_text(json.dumps(out, indent=1, default=float))
print("saved goal2_summary.json")
for pn in PANELS:
    ph = out["posthoc"][pn]
    print(pn, "P4 share", round(ph["P4_share_of_excess_over_W0"], 3),
          {w: (round(v["share_of_excess_over_W0"], 3), round(v["S3s_13"], 3), round(v["gap_share"], 3), v["active"]) for w, v in ph["one_trait_worlds"].items()})
