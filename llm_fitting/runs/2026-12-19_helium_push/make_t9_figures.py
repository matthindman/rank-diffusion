#!/usr/bin/env python3
"""Generate definitive T9 Master Figures (zero-caveat, canonical P4_m3_9sc baseline):
  4. fig4_t9_gammaL_and_sv_master.png : Goal 2 X-CRPS/HEAD/Tilt + Gate v1 (P4 gL=0/0.5/1.0 vs SV)
  5. fig5_t9_goal1_and_ne_clock.png   : Unbiased lagged-rank N vs E Attention Clock + Goal 1 52w tails
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

HERE = Path(__file__).resolve().parent
OUT_DIR = HERE / "outputs"
FIG_DIR = HERE / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.size": 9.0,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "figure.dpi": 180,
})


def make_fig4():
    panels = [
        ("facebook_a", "FB Era A", "26"),
        ("instagram_hm", "IG §2z-c", "13"),
        ("reddit_submissions_long", "Reddit Subm.", "52"),
        ("reddit_comments_ext", "Reddit Comm.", "52"),
    ]
    e7_map = {nm: json.loads((OUT_DIR / f"exp7_master_{nm}.json").read_text()) for nm, _, _ in panels}
    e8 = json.loads((OUT_DIR / "exp8_p4_gammaL_and_ne.json").read_text())

    models = [
        ("P4_m3_9sc", "P4 ($\\gamma_L=0.0$)", "#1f77b4"),
        ("P4_gL05", "P4 ($\\gamma_L=0.5$)", "#17becf"),
        ("P4_gL10", "P4 ($\\gamma_L=1.0$)", "#2ca02c"),
        ("SV_gL05", "SV ($\\gamma_L=0.5$)", "#ff7f0e"),
        ("SV_gL10", "SV ($\\gamma_L=1.0$)", "#d62728"),
    ]

    fig, axes = plt.subplots(1, 3, figsize=(13.8, 4.3))
    x = np.arange(len(panels))
    w = 0.16

    # Panel A: Gate v1 relative error (lower = better; dashed black = persistence baseline)
    ax = axes[0]
    for j, (mk, ml, col) in enumerate(models):
        if mk == "SV_gL10":
            vals = [e7_map[nm]["gate_v1"]["models"]["SV_gL10"]["mean"] for nm, _, _ in panels]
        elif mk == "P4_gL10":
            vals = [e8["panels"][nm]["gate_gL10"]["P4_gL10_mean"] for nm, _, _ in panels]
        else:
            vals = [e7_map[nm]["gate_v1"]["models"][mk]["mean"] for nm, _, _ in panels]
        ax.bar(x + (j - 2.0) * w, vals, width=w, color=col, label=ml)
    for i, (nm, _, _) in enumerate(panels):
        b = e7_map[nm]["gate_v1"]["baseline_mean"]
        if b < 0.6:  # IG baseline is 0.81 (off-scale); annotate instead
            ax.plot([i - 0.42, i + 0.42], [b, b], color="black", lw=2.0, ls="--", label="Baseline" if i == 0 else None)
        else:
            ax.text(i - 0.18, 0.56, "IG base = 0.81", ha="center", va="top", fontsize=6.4, color="#333333")
    ax.set_xticks(x)
    ax.set_xticklabels([lbl for _, lbl, _ in panels], fontsize=8.3)
    ax.set_ylabel("Exact Frozen Gate v1 Rel. Error")
    ax.set_title("A. Gate v1 Across 4 Flagship Panels")
    ax.set_ylim(0, 0.59)
    fig.legend(*ax.get_legend_handles_labels(), frameon=False, fontsize=8.0, loc="upper center", ncol=6, bbox_to_anchor=(0.5, 1.07))

    # Panel B: Long-horizon Calm - Volatile 90% coverage tilt (pp)
    ax = axes[1]
    for j, (mk, ml, col) in enumerate(models):
        vals = [e7_map[nm]["goal2"]["scores"][mk][hp]["tilt_pp"] for nm, _, hp in panels]
        ax.bar(x + (j - 2.0) * w, vals, width=w, color=col)
    ax.axhline(0.0, color="black", lw=0.9)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{lbl}\n(h={hp})" for _, lbl, hp in panels], fontsize=8.0)
    ax.set_ylabel("cov90(calm) − cov90(volatile) [pp]")
    ax.set_title("B. Calm-to-Volatile Tilt (Fork C)")

    # Panel C: Goal 2 X-CRPS % diff vs P4 (gamma_L=0.0) across ALL 4 panels (long horizon)
    ax = axes[2]
    for j, (mk, ml, col) in enumerate(models):
        vals = []
        for nm, _, hp in panels:
            base = e7_map[nm]["goal2"]["scores"]["P4_m3_9sc"][hp]["all"]["crps"]
            cur = e7_map[nm]["goal2"]["scores"][mk][hp]["all"]["crps"]
            vals.append(100.0 * (cur - base) / max(base, 1e-9))
        ax.bar(x + (j - 2.0) * w, vals, width=w, color=col)
    ax.axhline(0.0, color="black", lw=0.9)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{lbl}\n(h={hp})" for _, lbl, hp in panels], fontsize=8.0)
    ax.set_ylabel("X-CRPS Δ vs. P4 ($\\gamma_L=0$) [%]")
    ax.set_title("C. Long-Horizon X-CRPS (lower = better)")

    fig.tight_layout()
    out = FIG_DIR / "fig4_t9_gammaL_and_sv_master.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


def make_fig5():
    ne = json.loads((OUT_DIR / "exp8_ne_unbiased.json").read_text())
    e8 = json.loads((OUT_DIR / "exp8_p4_gammaL_and_ne.json").read_text())
    e6p = json.loads((OUT_DIR / "exp6_canonical_portfolio_boundary.json").read_text())["portfolio"]

    fig, axes = plt.subplots(1, 3, figsize=(13.8, 4.15))

    # Panel A: Unbiased (lagged_rank, min_fit_lag=4) dynamic volatility share in N vs E
    ax = axes[0]
    p_list = [("facebook_a", "FB Era A"), ("reddit_comments_ext", "Reddit Comm."), ("reddit_submissions_long", "Reddit Subm.")]
    x = np.arange(len(p_list))
    w = 0.24
    for j, (tk, tl, col) in enumerate([("total_X", "Total X", "#6c757d"), ("items_N", "Items N", "#1f77b4"), ("reach_E", "Reach E", "#d62728")]):
        vals = [100.0 * ne[nm][tk]["dyn_share"] for nm, _ in p_list]
        ax.bar(x + (j - 1) * w, vals, width=w, color=col, label=tl)
    ax.set_xticks(x)
    ax.set_xticklabels([lbl for _, lbl in p_list], fontsize=8.3)
    ax.set_ylabel("Dynamic SV share of log-var (%)")
    ax.set_title("A. Dynamic Attention Clock Lives in Reach E")
    ax.legend(frameon=False, fontsize=7.8)

    # Panel B: Exact 20-seed Goal 1 52w/26w Var/IQR^2 progression for P4 gamma_L = 0, 0.5, 1.0
    ax = axes[1]
    g_panels = [("facebook_a", "FB Era A\n(52w)", "viqr_52"),
                ("reddit_submissions_long", "Reddit Subm.\n(52w)", "viqr_52"),
                ("reddit_comments_ext", "Reddit Comm.\n(52w)", "viqr_52")]
    xg = np.arange(len(g_panels))
    wg = 0.19
    for j, (mk, ml, col) in enumerate([
        ("emp", "Empirical", "#222222"),
        ("P4_gL0.0", "P4 ($\\gamma_L=0.0$)", "#1f77b4"),
        ("P4_gL0.5", "P4 ($\\gamma_L=0.5$)", "#17becf"),
        ("P4_gL1.0", "P4 ($\\gamma_L=1.0$)", "#2ca02c"),
    ]):
        vals = [e8["panels"][nm]["goal1"]["emp"][vk] if mk == "emp" else e8["panels"][nm]["goal1"]["models"][mk][vk]
                for nm, _, vk in g_panels]
        ax.bar(xg + (j - 1.5) * wg, vals, width=wg, color=col, label=ml)
    ax.axhline(1.0, color="black", lw=0.8, alpha=0.5)
    ax.set_xticks(xg)
    ax.set_xticklabels([lbl for _, lbl, _ in g_panels], fontsize=8.0)
    ax.set_ylabel("52-Week Tail Ratio Var/(IQR/1.349)²")
    ax.set_title("B. Goal 1: 52w Tail Recovery (20 seeds)")
    ax.set_ylim(0, 2.28)
    ax.legend(frameon=False, fontsize=7.2, loc="upper left", ncol=2)

    # Panel C: Canonical §2z-dc disjoint-block portfolio gamma_N with 90% CIs
    ax = axes[2]
    pf_order = [
        ("reddit_comments_ext", "Reddit\nComm.\n(131×)"),
        ("reddit_submissions_long", "Reddit\nSubm.\n(24×)"),
        ("stackoverflow_items", "Stack Ov.\nItems\n(126×)"),
        ("facebook_a", "FB Era A\n(3×)"),
    ]
    xp = np.arange(len(pf_order))
    gs = [e6p[nm]["parts"]["items"]["gamma"] for nm, _ in pf_order]
    lo = [gs[i] - e6p[nm]["parts"]["items"]["q05"] for i, (nm, _) in enumerate(pf_order)]
    hi = [e6p[nm]["parts"]["items"]["q95"] - gs[i] for i, (nm, _) in enumerate(pf_order)]
    colors = ["#1f77b4", "#17becf", "#d62728", "#6c757d"]
    ax.bar(xp, gs, color=colors, alpha=0.88, width=0.52)
    ax.errorbar(xp, gs, yerr=[lo, hi], fmt="none", ecolor="black", capsize=4, lw=1.2)
    ax.axhline(0.50, color="black", ls="--", lw=1.2, label="Independent items (0.50)")
    ax.axhspan(0.15, 0.20, color="#999999", alpha=0.18, label="Economic firms (0.15–0.20)")
    ax.set_xticks(xp)
    ax.set_xticklabels([lbl for _, lbl in pf_order], fontsize=7.6)
    ax.set_ylabel("Item-count scaling exponent $\\gamma_N$")
    ax.set_title("C. Canonical §2z-dc Portfolio Test")
    ax.set_ylim(0, 0.56)
    ax.legend(frameon=False, fontsize=7.2, loc="upper left")

    fig.tight_layout()
    out = FIG_DIR / "fig5_t9_goal1_and_ne_clock.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


if __name__ == "__main__":
    make_fig4()
    make_fig5()
