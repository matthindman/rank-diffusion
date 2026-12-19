#!/usr/bin/env python3
"""Goal 2 diagnostic figure (internal): data against the simulated worlds, four development panels.

Rows: A pooled Var/IQR ratio by horizon (the Fig. 1C statistic); B the same ratio after each outlet is put
on its own scale (S1); C persistent between-outlet spread of movement size by horizon (split-half
log-variance covariance, S3_s); D the jump-gap share the estimator measures on simulated panels;
E retention of big rises and big falls 52 weeks on (26 on Instagram; POST HOC).
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker as mticker  # noqa: E402
import numpy as np  # noqa: E402

HERE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]
NAME = {"facebook_a": "Facebook", "instagram_hm": "Instagram*", "reddit_comments_ext": "Reddit Comments",
        "reddit_submissions_long": "Reddit Submissions"}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
COL = {"P4": "#257de0", "Jstar": "#f47230", "Hstar": "#00b894", "W0": "#9c9c9c", "P4v": "#257de0"}
LAB = {"P4": "P4 (paper model)", "Jstar": "J* rare big jumps", "Hstar": "H* heterogeneity", "W0": "W0 smooth",
       "P4v": "P4 + one volatility trait (post hoc)"}


def med_band(rows, stat, h):
    a = np.array([(r.get(stat, {}) or {}).get(str(h), np.nan) for r in rows], float)
    a = a[np.isfinite(a)]
    if a.size == 0:
        return np.nan, np.nan, np.nan
    return float(np.median(a)), float(np.percentile(a, 5)), float(np.percentile(a, 95))


def style(ax):
    ax.grid(True, color=GRID, lw=0.6)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.tick_params(labelsize=7, colors=INK2)


def main():
    res = {p: json.loads((HERE / f"results_{p}.json").read_text()) for p in PANELS if (HERE / f"results_{p}.json").exists()}
    ph = {p: json.loads((HERE / f"posthoc_{p}.json").read_text()) for p in PANELS if (HERE / f"posthoc_{p}.json").exists()}
    boot = json.loads((HERE / "s5_boot_data.json").read_text()) if (HERE / "s5_boot_data.json").exists() else {}
    fig, axes = plt.subplots(5, 4, figsize=(12.5, 14.5))
    for j, pn in enumerate(PANELS):
        if pn not in res:
            continue
        r = res[pn]
        ev = r["eval"]
        d = r["data"]
        # A: pooled ratio
        ax = axes[0, j]
        hs = [int(h) for h in d["P0"] if d["P0"][h] is not None]
        for w in ("W0", "P4", "Jstar", "Hstar"):
            m = [med_band(ev[w], "P0", h) for h in hs]
            ax.plot(hs, [x[0] for x in m], color=COL[w], lw=1.6, marker="o", ms=3, label=LAB[w])
            ax.fill_between(hs, [x[1] for x in m], [x[2] for x in m], color=COL[w], alpha=0.15, lw=0)
        ax.plot(hs, [d["P0"][str(h)] for h in hs], color=INK, lw=2.0, marker="o", ms=4, label="data")
        ax.set_xscale("log")
        ax.set_xticks(hs)
        ax.xaxis.set_minor_formatter(mticker.NullFormatter())
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_xticklabels([str(h) for h in hs])
        ax.axhline(1.0, color=INK2, lw=0.6, ls=":")
        ax.set_title(NAME[pn], fontsize=9, color=INK, loc="left", fontweight="bold")
        if j == 0:
            ax.set_ylabel("A  pooled Var/IQR² ratio\n(Fig. 1C statistic)", fontsize=8, color=INK)
        style(ax)
        # B: within-outlet standardized ratio S1
        ax = axes[1, j]
        hs1 = [int(h) for h in d["S1"]]
        for w in ("W0", "P4", "Jstar", "Hstar"):
            m = [med_band(ev[w], "S1", h) for h in hs1]
            ax.plot(hs1, [x[0] for x in m], color=COL[w], lw=1.6, marker="o", ms=3)
            ax.fill_between(hs1, [x[1] for x in m], [x[2] for x in m], color=COL[w], alpha=0.15, lw=0)
        bb = r.get("data_boot", {})
        ax.plot(hs1, [d["S1"][str(h)] for h in hs1], color=INK, lw=2.0, marker="o", ms=4)
        for h in hs1:
            b = bb.get(f"S1|{h}")
            if b:
                ax.plot([h, h], [b["lo"], b["hi"]], color=INK, lw=1.0)
        ax.set_xscale("log")
        ax.set_xticks(hs1)
        ax.xaxis.set_minor_formatter(mticker.NullFormatter())
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_xticklabels([str(h) for h in hs1])
        ax.axhline(1.0, color=INK2, lw=0.6, ls=":")
        if j == 0:
            ax.set_ylabel("B  same ratio, each outlet\non its own scale (S1)", fontsize=8, color=INK)
        style(ax)
        # C: persistent heterogeneity S3_s
        ax = axes[2, j]
        hs3 = [int(h) for h in d["S3_s"]]
        for w in ("W0", "P4", "Jstar", "Hstar"):
            m = [med_band(ev[w], "S3_s", h) for h in hs3]
            ax.plot(hs3, [x[0] for x in m], color=COL[w], lw=1.6, marker="o", ms=3)
            ax.fill_between(hs3, [x[1] for x in m], [x[2] for x in m], color=COL[w], alpha=0.15, lw=0)
        if pn in ph and "P4v" in ph[pn].get("eval", {}):
            m = [med_band(ph[pn]["eval"]["P4v"], "S3_s", h) for h in hs3]
            ax.plot(hs3, [x[0] for x in m], color=COL["P4v"], lw=1.4, ls="--", marker="s", ms=3, label=LAB["P4v"])
        ax.plot(hs3, [d["S3_s"][str(h)] for h in hs3], color=INK, lw=2.0, marker="o", ms=4)
        ax.set_xscale("log")
        ax.set_xticks(hs3)
        ax.xaxis.set_minor_formatter(mticker.NullFormatter())
        ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_xticklabels([str(h) for h in hs3])
        ax.set_ylim(0.2, 1.0)
        if j == 0:
            ax.set_ylabel("C  persistent spread of\nmovement size (S3_s)", fontsize=8, color=INK)
        style(ax)
        # D: identification
        ax = axes[3, j]
        idr = r.get("ident", {})
        ws = [w for w in ("P4", "Jstar", "W0", "Hstar") if w in idr]
        if pn in ph:
            ws += [w for w in ("P4v",) if w in ph[pn].get("ident", {})]
        for i, w in enumerate(ws):
            rows = idr[w] if w in idr else ph[pn]["ident"][w]
            g = [x["gap_share"] for x in rows]
            ax.scatter(np.full(len(g), i) + np.linspace(-0.12, 0.12, len(g)), g, s=14, color=COL[w],
                       edgecolor="white", lw=0.5, zorder=3)
        ax.axhline(r["fit"]["data_gap_share"], color=INK, lw=1.6)
        ax.text(len(ws) - 0.5, r["fit"]["data_gap_share"], " data", fontsize=7, color=INK, va="bottom", ha="right")
        ax.axhline(0.20, color=INK2, lw=0.8, ls="--")
        ax.text(-0.45, 0.205, "activation 0.20", fontsize=6.5, color=INK2, va="bottom")
        ax.set_xticks(range(len(ws)))
        ax.set_xticklabels([{"P4": "P4", "Jstar": "J*", "W0": "W0", "Hstar": "H*", "P4v": "P4v"}[w] for w in ws], fontsize=7)
        ax.set_ylim(-0.03, 1.03)
        if j == 0:
            ax.set_ylabel("D  jump-gap share measured\non simulated panels", fontsize=8, color=INK)
        style(ax)
        # E: retention of big rises and falls (POST HOC)
        ax = axes[4, j]
        L = "26" if pn == "instagram_hm" else "52"
        xs = {"up": 0, "down": 1}
        if pn in ph:
            for w, off in (("W0", -0.24), ("P4", -0.08), ("Jstar", 0.08)):
                rows = ph[pn]["eval"].get(w, [])
                for k in ("up", "down"):
                    a = np.array([((x.get("S5", {}) or {}).get(L, {}) or {}).get(f"slope_big_{k}", np.nan) for x in rows], float)
                    a = a[np.isfinite(a)]
                    if a.size:
                        ax.plot([xs[k] + off] * 2, [np.percentile(a, 5), np.percentile(a, 95)], color=COL[w], lw=2.2,
                                solid_capstyle="round")
                        ax.plot(xs[k] + off, np.median(a), "o", color=COL[w], ms=4, mec="white", mew=0.6)
        b = boot.get(f"{pn}|L{L}")
        if b:
            for k in ("up", "down"):
                ax.plot([xs[k] + 0.24] * 2, b["ci90"][k], color=INK, lw=2.2, solid_capstyle="round")
                ax.plot(xs[k] + 0.24, b["point"][k], "o", color=INK, ms=5, mec="white", mew=0.6)
        ax.set_xticks([0, 1])
        ax.set_xticklabels(["big rises", "big falls"], fontsize=7.5)
        ax.set_xlim(-0.5, 1.5)
        ax.set_ylim(-0.05, 1.15)
        ax.axhline(1.0, color=INK2, lw=0.6, ls=":")
        if j == 0:
            ax.set_ylabel(f"E  share of a big 13-wk move\nstill there 52 wk later (26 IG)", fontsize=8, color=INK)
        style(ax)
    # legends
    h1, l1 = axes[0, 0].get_legend_handles_labels()
    h2, l2 = axes[2, 0].get_legend_handles_labels()
    fig.legend(h1 + h2, l1 + l2, loc="upper center", ncol=6, fontsize=8, frameon=False, bbox_to_anchor=(0.5, 0.995))
    fig.text(0.5, 0.004,
             "Bands: 5–95% over 20 simulated seeds; data whiskers: entity bootstrap 5–95%. Rows A–D pre-registered "
             "(PREDICTIONS.md); row C uses the covariance form of S3, row E is POST HOC.\n"
             "J* and H* are calibrated to the data's pooled ratio over h = 13–52; both hit their grid ends "
             "except H* on Facebook. Instagram* is the censoring-apparatus panel (T = 52).",
             ha="center", fontsize=7, color=INK2)
    fig.tight_layout(rect=(0, 0.03, 1, 0.975))
    for ext in ("png", "pdf"):
        fig.savefig(HERE / f"fig_goal2_mechanism.{ext}", dpi=170)
    print("saved fig_goal2_mechanism.png/.pdf")


if __name__ == "__main__":
    main()
