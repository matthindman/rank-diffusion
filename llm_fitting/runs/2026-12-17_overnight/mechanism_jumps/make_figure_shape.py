#!/usr/bin/env python3
"""POST HOC figure: the shape of big moves, data against the worlds (internal diagnostic).
Row 1: fresh sudden 4-week moves, median path as a share of the move (Reddit panels, rises and falls).
Row 2: fresh 13-week moves, the same (Reddit panels).
Row 3: (a) the Fig. 1C ratio at the longest horizon on raw levels, 13-week means and a 5-week running median;
(b) retention of big 13-week rises and falls 52 weeks on (26 Instagram*); (c) share of weekly realized
variance in moves beyond 4 local sigmas; (d) the data's excess over P4 in the pooled ratio at 13 weeks,
split into within-outlet and between-outlet parts."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

HERE = Path(__file__).resolve().parent
PANELS = ["facebook_a", "instagram_hm", "reddit_comments_ext", "reddit_submissions_long"]
SHORT = {"facebook_a": "FB", "instagram_hm": "IG*", "reddit_comments_ext": "Comments", "reddit_submissions_long": "Submissions"}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
COL = {"P4": "#257de0", "Jstar": "#f47230", "Hstar": "#00b894", "W0": "#9c9c9c", "SV": "#6a4ce2", "P4v": "#257de0"}
LAB = {"data": "data", "P4": "P4 (paper model)", "Jstar": "J* rarer, bigger jumps", "W0": "W0 smooth, no jumps",
       "Hstar": "H* persistent heterogeneity", "SV": "SV slowly varying volatility"}


def style(ax):
    ax.grid(True, color=GRID, lw=0.6)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.tick_params(labelsize=7, colors=INK2)


def med_path(rows, key, sign):
    P = []
    for r in rows:
        b = (r.get(key) or {}).get(sign) or {}
        if "median" in b:
            P.append(np.array(b["median"], float))
    if not P:
        return None
    return np.nanmedian(np.vstack(P), axis=0)


def main():
    data = json.loads((HERE / "shape_posthoc_data.json").read_text())
    W = {p: json.loads((HERE / f"shape_worlds_{p}.json").read_text())["worlds"]
         for p in PANELS if (HERE / f"shape_worlds_{p}.json").exists()}
    B = {p: json.loads((HERE / f"bns_{p}.json").read_text()) for p in PANELS if (HERE / f"bns_{p}.json").exists()}
    dec = json.loads((HERE / "decompose.json").read_text())
    fig, axes = plt.subplots(3, 4, figsize=(13, 10.2))
    cols = [("reddit_comments_ext", "up"), ("reddit_comments_ext", "down"), ("reddit_submissions_long", "up"),
            ("reddit_submissions_long", "down")]
    for row, key, xlab in ((0, "B_event_study", "weeks from the start of a sudden 4-week move"),
                           (1, "B13_event_study", "weeks from the start of a 13-week move")):
        for j, (pn, sg) in enumerate(cols):
            ax = axes[row, j]
            d = data[pn].get(key, {})
            if not d or "median" not in d.get(sg, {}):
                ax.set_visible(False)
                continue
            ks = np.array(d["ks"])
            for w in ("W0", "Hstar", "P4", "Jstar"):
                m = med_path(W.get(pn, {}).get(w, []), key, sg)
                if m is not None:
                    ax.plot(ks, m, color=COL[w], lw=1.5, label=LAB[w] if (row == 0 and j == 0) else None)
            ax.fill_between(ks, d[sg]["q25"], d[sg]["q75"], color=INK, alpha=0.10, lw=0)
            ax.plot(ks, d[sg]["median"], color=INK, lw=2.2, label="data (median, IQR shaded)" if (row == 0 and j == 0) else None)
            ax.axhline(0, color=INK2, lw=0.6)
            ax.axhline(1, color=INK2, lw=0.6, ls=":")
            ax.set_ylim(-0.6, 1.5)
            ttl = f"{SHORT[pn]}: {'rises' if sg == 'up' else 'falls'} (n = {d[sg]['n']})"
            ax.set_title(ttl, fontsize=8.5, color=INK, loc="left")
            ax.set_xlabel(xlab, fontsize=7, color=INK2)
            if j == 0:
                ax.set_ylabel("level change as a share of the move", fontsize=7.5, color=INK)
            style(ax)
    # row 3a: smoothed Fig. 1C ratio at the longest horizon
    ax = axes[2, 0]
    xs = np.arange(len(PANELS))
    for i, pn in enumerate(PANELS):
        hl = "26" if pn == "instagram_hm" else "52"
        g = data[pn].get("G_smoothed_p0", {})
        for k, (nm, mk) in enumerate((("raw", "o"), ("mean13", "s"), ("median5", "D"))):
            x = i + (k - 1) * 0.22
            v = g.get(f"{nm}|{hl}")
            if v is not None:
                ax.plot(x, v, mk, color=INK, ms=5, mfc=INK if nm == "raw" else "white", mew=1.2,
                        label={"raw": "data, weekly levels", "mean13": "data, 13-wk means", "median5": "data, 5-wk median"}[nm] if i == 0 else None)
            for w in ("P4", "W0"):
                vals = [((r.get("G_smoothed_p0") or {}).get(f"{nm}|{hl}")) for r in W.get(pn, {}).get(w, [])]
                vals = [v for v in vals if v is not None]
                if vals:
                    ax.plot(x, np.median(vals), mk, color=COL[w], ms=4.5, mfc="white" if nm != "raw" else COL[w], mew=1.0,
                            label=(f"{w} (same smoothing)" if (i == 0 and nm == "raw") else None))
    ax.axhline(1, color=INK2, lw=0.6, ls=":")
    ax.set_xticks(xs)
    ax.set_xticklabels([SHORT[p] for p in PANELS], fontsize=7.5)
    ax.set_title("Fig. 1C ratio, 52 wk (IG* 26): raw vs smoothed", fontsize=8.5, color=INK, loc="left")
    ax.legend(fontsize=6, frameon=False, loc="upper left")
    style(ax)
    # row 3b: retention by sign with a look-ahead-free universe (selection_check.py)
    ax = axes[2, 1]
    SEL = {p: json.loads((HERE / f"selection_{p}.json").read_text()) for p in PANELS if (HERE / f"selection_{p}.json").exists()}
    for i, pn in enumerate(PANELS):
        if pn not in SEL:
            continue
        J = SEL[pn]
        for s_, g0, mk, lab in (("z_up", -0.2, "o", "rises"), ("z_down", 0.2, "v", "falls")):
            for w, off in (("P4", -0.10), ("SV", -0.03), ("Jstar", 0.04)):
                vals = [r["PRE"][s_] for r in J["worlds"].get(w, [])]
                vals = [v for v in vals if v is not None and np.isfinite(v)]
                if vals:
                    ax.plot([i + g0 + off] * 2, [min(vals), max(vals)], color=COL[w], lw=2.6, alpha=0.8, solid_capstyle="round",
                            label={"P4": "P4", "SV": "SV", "Jstar": "J*"}[w] if (i == 0 and s_ == "z_up") else None)
            ax.plot(i + g0 + 0.11, J["data"]["FULL"][s_], mk, color=INK, ms=6, mfc="white", mew=1.0,
                    label="data, whole-panel univ." if (i == 0 and s_ == "z_up") else None)
            ax.plot(i + g0 + 0.11, J["data"]["PRE"][s_], mk, color=INK, ms=4.5,
                    label="data, pre-move univ." if (i == 0 and s_ == "z_up") else None)
    ax.axhline(1, color=INK2, lw=0.6, ls=":")
    ax.axhline(0, color=INK2, lw=0.6)
    ax.set_xticks(xs)
    ax.set_xticklabels([SHORT[p] for p in PANELS], fontsize=7.5)
    ax.set_ylim(-0.62, 1.22)
    ax.set_yticks([0, 0.25, 0.5, 0.75, 1.0])
    ax.set_title("big 13-wk rises (●) and falls (▼) kept", fontsize=8.5, color=INK, loc="left")
    ax.text(0.99, 0.02, "worlds: pre-move universe\nkept L wk on: FB 26, IG* 13, Reddit 52", transform=ax.transAxes,
            ha="right", va="bottom", fontsize=5.4, color=INK2)
    ax.legend(fontsize=5.4, frameon=False, loc="lower left", ncol=1, handlelength=1.2)
    style(ax)
    # row 3c: BNS big share at h = 1
    ax = axes[2, 2]
    for i, pn in enumerate(PANELS):
        if pn not in B:
            continue
        dv = B[pn]["data"].get("1", {}).get("big_share_pooled")
        if dv is not None:
            ax.plot(i, dv, "o", color=INK, ms=6, label="data" if i == 0 else None)
        for w, off in (("P4", -0.2), ("Jstar", -0.07), ("W0", 0.07), ("SV", 0.2)):
            vals = [((r.get("bns") or {}).get("1") or {}).get("big_share_pooled") for r in B[pn].get("worlds", {}).get(w, [])]
            vals = [v for v in vals if v is not None]
            if vals:
                ax.plot(i + off, np.median(vals), "s", color=COL[w], ms=4, label=LAB[w] if i == 0 else None)
    ax.set_yscale("log")
    ax.set_xticks(xs)
    ax.set_xticklabels([SHORT[p] for p in PANELS], fontsize=7.5)
    ax.set_title("weekly variance beyond 4 local σ", fontsize=8.5, color=INK, loc="left")
    ax.legend(fontsize=6, frameon=False, loc="upper left")
    style(ax)
    # row 3d: within vs between excess at 13
    ax = axes[2, 3]
    for i, pn in enumerate(PANELS):
        e = dec.get(pn, {}).get("13", {}).get("excess_over_P4")
        if not e:
            continue
        ax.bar(i - 0.17, e["within"], width=0.32, color=INK, label="within outlets" if i == 0 else None)
        ax.bar(i + 0.17, e["between"], width=0.32, color=COL["Hstar"], label="between outlets" if i == 0 else None)
    ax.axhline(0, color=INK2, lw=0.6)
    ax.set_xticks(xs)
    ax.set_xticklabels([SHORT[p] for p in PANELS], fontsize=7.5)
    ax.set_title("data − P4, log pooled ratio, 13 wk", fontsize=8.5, color=INK, loc="left")
    ax.legend(fontsize=6.5, frameon=False, loc="upper left")
    style(ax)
    h1, l1 = axes[0, 0].get_legend_handles_labels()
    fig.legend(h1, l1, loc="upper center", ncol=6, fontsize=7.5, frameon=False, bbox_to_anchor=(0.5, 0.995))
    fig.text(0.5, 0.005, "POST HOC (exploratory; not in PREDICTIONS.md). Worlds: median over 5 seeds. Event studies: fresh moves "
             "(|z| > 4 for 4-wk, > 3 for 13-wk; no move above 2.5 in the 26 weeks before), band-week-demeaned levels.",
             ha="center", fontsize=7, color=INK2)
    fig.tight_layout(rect=(0, 0.02, 1, 0.975))
    for ext in ("png", "pdf"):
        fig.savefig(HERE / f"fig_goal2_shape.{ext}", dpi=170)
    print("saved fig_goal2_shape.png/.pdf")


if __name__ == "__main__":
    main()
