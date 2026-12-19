#!/usr/bin/env python3
"""Generate 3 publication-grade figures for REPORT_GEMINI_HELIUM.md:
  1. fig1_sv_theory_identifiability.png : Exact kurtosis-decay theorem + 4-world identifiability matrix
  2. fig2_external_platforms.png         : Stack Overflow + GitHub stylized facts vs. FB / IG / Reddit
  3. fig3_coverage_tilt_and_models.png   : Calm-to-volatile coverage tilt decomposition & X-CRPS comparison
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

HERE = Path(__file__).resolve().parent
OUT_DIR = HERE / "outputs"
FIG_DIR = HERE / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)
sys.path.insert(0, str(HERE))
import sv_theory as svt  # noqa: E402

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.size": 9.5,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "figure.dpi": 180,
})


def make_fig1():
    p = OUT_DIR / "exp1_identifiability.json"
    if not p.exists():
        print("Missing exp1_identifiability.json")
        return
    d = json.loads(p.read_text())
    worlds = d["worlds"]

    fig, axes = plt.subplots(1, 3, figsize=(13.2, 4.1))

    # Panel A: Exact analytical kurtosis-decay theorem (3 mechanisms!)
    hs = np.arange(1, 53)
    k_stat = svt.exact_sv_excess_kurtosis(hs, s_dyn=0.0, rho_h=0.0, s_stat=0.60, gamma_L=1.0)
    k_jump = svt.exact_jump_excess_kurtosis(hs, sL2=0.0036, lam_j=0.02, c_j=0.06, jump_dist="gaussian")
    k_sv = svt.exact_sv_excess_kurtosis(hs, s_dyn=0.75, rho_h=0.88, s_stat=0.0, gamma_L=0.0)
    # Normalize each curve to 1.0 at h=1 to showcase the SHAPE fingerprint!
    ax = axes[0]
    ax.plot(hs, k_stat / k_stat[0], lw=2.3, color="#6c757d", ls="--", label="Static trait (const)")
    ax.plot(hs, k_sv / k_sv[0], lw=2.6, color="#d62728", label="Attention-clock SV ($\\rho_h=0.88$)")
    ax.plot(hs, k_jump / k_jump[0], lw=2.3, color="#1f77b4", ls=":", label="Poisson jumps ($1/h$)")
    ax.set_xlabel("Horizon $h$ (weeks)")
    ax.set_ylabel("Normalized excess kurtosis $\\kappa_4(h)/\\kappa_4(1)$")
    ax.set_title("A. Exact Kurtosis-Decay Fingerprints")
    ax.set_ylim(-0.02, 1.08)
    ax.legend(frameon=False, fontsize=8.3)

    # Panel B: Planted worlds — Var/IQR^2(h) raw vs out-of-block within-outlet
    ax = axes[1]
    colors = {
        "W1_static_gauss": "#6c757d",
        "W2_discrete_jump": "#1f77b4",
        "W3_pure_sv": "#d62728",
        "W4_static_gL1": "#9467bd",
    }
    labels = {
        "W1_static_gauss": "W1: Static ($\\gamma_L=0$)",
        "W2_discrete_jump": "W2: Discrete jumps",
        "W3_pure_sv": "W3: Pure SV (0 jumps)",
        "W4_static_gL1": "W4: Static ($\\gamma_L=1$)",
    }
    hs_w = [1, 4, 13, 26, 52]
    for wn, wd in worlds.items():
        yr = [wd["var_iqr_by_h"].get(str(h)) for h in hs_w]
        yw = [wd["var_iqr_within_by_h"].get(str(h)) for h in hs_w]
        ax.plot(hs_w, yr, marker="o", lw=2.0, color=colors[wn], label=labels[wn])
        ax.plot(hs_w, yw, marker="s", lw=1.2, ls="--", color=colors[wn], alpha=0.65)
    ax.axhline(1.0, color="black", lw=0.8, alpha=0.5)
    ax.set_xlabel("Horizon $h$ (weeks)")
    ax.set_ylabel("Tail ratio $\\mathrm{Var}/(\\mathrm{IQR}/1.349)^2$")
    ax.set_title("B. Planted Worlds (solid=raw, dash=within)")
    ax.legend(frameon=False, fontsize=7.8, loc="upper right")

    # Panel C: Identifiability matrix bar chart (SV dyn_share vs P4 jump fire rate vs C_abs(1))
    ax = axes[2]
    wnames = list(worlds.keys())
    x = np.arange(len(wnames))
    w = 0.25
    sv_dyn = [worlds[k]["sv_est_s_dyn"] or 0.0 for k in wnames]
    p4_fire = [worlds[k]["p4_jumps_fired_frac"] or 0.0 for k in wnames]
    c_lag1 = [(worlds[k]["c_abs_lag1"] or 0.0) * 10.0 for k in wnames]  # scaled x10 for visual comparison
    ax.bar(x - w, sv_dyn, width=w, color="#d62728", label="SV est. $\\hat{s}_{\\mathrm{dyn}}$")
    ax.bar(x, p4_fire, width=w, color="#1f77b4", label="P4 $c_J$ fired frac")
    ax.bar(x + w, c_lag1, width=w, color="#2ca02c", label="$10\\times C_{\\mathrm{abs}}(1)$")
    ax.set_xticks(x)
    ax.set_xticklabels(["W1\nStatic\n($\\gamma_L=0$)", "W2\nDiscrete\nJumps", "W3\nPure SV\n(0 jumps)", "W4\nStatic\n($\\gamma_L=1$)"], fontsize=8)
    ax.set_ylabel("Metric value")
    ax.set_title("C. Why P4 Gets Fooled & SV Separates")
    ax.legend(frameon=False, fontsize=8.0, loc="upper left")

    fig.tight_layout()
    out = FIG_DIR / "fig1_sv_theory_identifiability.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


def make_fig2():
    panel_order = [
        ("stackoverflow_views", "SO Views (EXT)", "#d62728"),
        ("stackoverflow_items", "SO Items (EXT)", "#ff7f0e"),
        ("github_stars", "GH Stars (EXT)", "#1f77b4"),
        ("github_activity", "GH Activity (EXT)", "#17becf"),
        ("facebook_cutdown", "FB Pages (DEV)", "#2ca02c"),
        ("instagram_hm", "IG §2z-c (DEV)", "#9467bd"),
        ("reddit_2024", "Reddit '24 (DEV)", "#8c564b"),
    ]
    loaded = []
    for k, lbl, col in panel_order:
        fp = OUT_DIR / f"exp2_{k}.json"
        if fp.exists():
            loaded.append((k, lbl, col, json.loads(fp.read_text())))
    if not loaded:
        print("No exp2 JSONs found for fig2")
        return

    fig, axes = plt.subplots(1, 3, figsize=(13.6, 4.2))

    # Panel A: Tail ratio Var/IQR^2(h) across ALL platforms
    ax = axes[0]
    for k, lbl, col, d in loaded:
        hs = d["tail"]["horizons"]
        ys = d["tail"]["var_iqr_raw"]
        ls = "-" if d["is_external"] else "--"
        ax.plot(hs, ys, marker="o", ms=4, lw=2.0 if d["is_external"] else 1.4, ls=ls, color=col, label=lbl)
    ax.axhline(1.0, color="black", lw=0.8, alpha=0.5)
    ax.set_xlabel("Horizon $h$ (weeks)")
    ax.set_ylabel("Tail ratio $\\mathrm{Var}/(\\mathrm{IQR}/1.349)^2$")
    ax.set_title("A. Heavy Tails Persist Across Platforms")
    ax.legend(frameon=False, fontsize=7.3, loc="upper right")

    # Panel B: Log-volatility autocovariance 4*Cov(log|r_t|, log|r_{t+k}|)
    ax = axes[1]
    for k, lbl, col, d in loaded:
        lags = d["acf_sv"]["lags"]
        cov4 = d["acf_sv"]["cov4_log"]
        # Plot lags >= 2 to avoid trivial MA(1) obs-noise overlap at k=1
        pts = [(lk, cv) for lk, cv in zip(lags, cov4) if lk >= 2 and lk <= 52]
        if not pts:
            continue
        xs, ys = zip(*pts)
        ls = "-" if d["is_external"] else "--"
        ax.plot(xs, ys, marker="o", ms=3.5, lw=2.0 if d["is_external"] else 1.4, ls=ls, color=col, label=lbl)
    ax.set_xlabel("Lag $k$ (weeks, $k \\geq 2$)")
    ax.set_ylabel("$4\\,\\mathrm{Cov}(\\log|r_t|,\\,\\log|r_{t+k}|)$")
    ax.set_title("B. Static Floor + Dynamic Decay (Attention Clock)")

    # Panel C: Within-outlet tail share at h=13w & split-half vol ratio
    ax = axes[2]
    names_c, sh_13, vol_r = [], [], []
    for k, lbl, col, d in loaded:
        hs = d["tail"]["horizons"]
        if 13 in hs:
            i = hs.index(13)
            ws = d["tail"]["within_share_excess"][i]
            if ws is not None:
                names_c.append(lbl.replace(" (EXT)", "\n(EXT)").replace(" (DEV)", "\n(DEV)"))
                sh_13.append(100.0 * ws)
                vol_r.append(d["acf_sv"]["split_half_ratio"] or 0.0)
    if names_c:
        x = np.arange(len(names_c))
        ax.bar(x - 0.18, sh_13, width=0.35, color="#d62728", alpha=0.88, label="Within-outlet 13w tail %")
        ax2 = ax.twinx()
        ax2.spines["top"].set_visible(False)
        ax2.bar(x + 0.18, vol_r, width=0.35, color="#1f77b4", alpha=0.85, label="Split-half var ratio (×)")
        ax2.axhline(2.0, color="#1f77b4", ls=":", lw=1.0, alpha=0.6)
        ax.set_xticks(x)
        ax.set_xticklabels(names_c, fontsize=6.4)
        ax.set_ylim(0, 160)
        ax.set_ylabel("Within-outlet excess tail (%)")
        ax2.set_ylabel("Volatile / Quiet next-half var (×)")
        ax2.set_ylim(0, 4.6)
        ax.set_title("C. Within-Outlet Tails & Volatility Trait")
        ax.legend(frameon=False, fontsize=7.2, loc="upper left")
        ax2.legend(frameon=False, fontsize=7.2, loc="upper right")

    fig.tight_layout()
    out = FIG_DIR / "fig2_external_platforms.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


def make_fig3():
    panel_order = [
        ("stackoverflow_views", "SO Views\n(h=26)"),
        ("stackoverflow_items", "SO Items\n(h=26)"),
        ("github_stars", "GH Stars\n(h=26)"),
        ("github_activity", "GH Activity\n(h=26)"),
        ("facebook_cutdown", "FB Pages\n(h=13)"),
        ("instagram_hm", "IG §2z-c\n(h=13)"),
    ]
    rows = []
    for k, lbl in panel_order:
        fp = OUT_DIR / f"exp2_{k}.json"
        if not fp.exists():
            continue
        d = json.loads(fp.read_text())
        h_pick = "26" if "26" in d["forecast"]["scores"]["M_P4_jump"] else "13"
        if h_pick not in d["forecast"]["scores"]["M_P4_jump"]:
            continue
        rows.append((k, lbl.replace("h=26", f"h={h_pick}").replace("h=13", f"h={h_pick}"), h_pick, d))
    if not rows:
        print("No exp2 JSONs found for fig3")
        return

    fig, axes = plt.subplots(1, 2, figsize=(11.8, 4.3))
    m_meta = [
        ("M_smooth", "Smooth ($c_J=0, \\gamma_L=0$)", "#6c757d"),
        ("M_P4_jump", "P4 Jump ($\\gamma_L=0$)", "#1f77b4"),
        ("M_P4_gL1", "P4 Jump ($\\gamma_L=1$)", "#9467bd"),
        ("M_SV_clock", "SV Attention Clock (0 jumps)", "#d62728"),
    ]
    x = np.arange(len(rows))
    w = 0.19

    # Panel A: Calm - Volatile 90% coverage tilt (pp)
    ax = axes[0]
    for j, (mk, ml, col) in enumerate(m_meta):
        vals = [d["forecast"]["scores"][mk][hp]["tilt_low_minus_high_pp"] or 0.0 for _, _, hp, d in rows]
        ax.bar(x + (j - 1.5) * w, vals, width=w, color=col, label=ml)
    ax.axhline(0.0, color="black", lw=0.9)
    ax.set_xticks(x)
    ax.set_xticklabels([r[1] for r in rows], fontsize=8)
    ax.set_ylabel("cov90(calm) − cov90(volatile) [pp]")
    ax.set_title("A. Calm-to-Volatile Coverage Tilt (Fork C Test)")
    ax.legend(frameon=False, fontsize=7.6)

    # Panel B: % X-CRPS change vs M_P4_jump (negative = better!)
    ax = axes[1]
    for j, (mk, ml, col) in enumerate(m_meta):
        if mk == "M_P4_jump":
            vals = [0.0] * len(rows)
        else:
            vals = []
            for _, _, hp, d in rows:
                base = d["forecast"]["scores"]["M_P4_jump"][hp]["crps"]
                cur = d["forecast"]["scores"][mk][hp]["crps"]
                vals.append(100.0 * (cur - base) / max(base, 1e-9))
        ax.bar(x + (j - 1.5) * w, vals, width=w, color=col, label=ml)
    ax.axhline(0.0, color="black", lw=0.9)
    ax.set_xticks(x)
    ax.set_xticklabels([r[1] for r in rows], fontsize=8)
    ax.set_ylabel("X-CRPS Δ vs. P4 Jump (%) [lower = better]")
    ax.set_title("B. Forecast Accuracy Relative to P4 Jump")

    fig.tight_layout()
    out = FIG_DIR / "fig3_coverage_tilt_and_models.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


if __name__ == "__main__":
    make_fig1()
    make_fig2()
    make_fig3()
