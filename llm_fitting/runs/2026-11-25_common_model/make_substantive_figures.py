#!/usr/bin/env python3
"""Dream Hybrid PNAS Double-Column Figures 1-4 (17.8 cm / 7.0 in, 300 dpi PNG + Type-42 PDF).

Synthesizes the strongest visual and structural innovations from the three-way blind
bake-off (Opus 5.5, Astra 6.2, and Antigravity) into one cohesive PNAS-native system:
  - True split Helvetica Neue weights (Regular/Medium/Bold/Italic/Light) via fontTools,
    absolute-inch Canvas precision, print-legible dark secondary/footnote ink (>= 5.9 pt),
    and automated zero-missing-glyph verification.
  - Warm-cool CVD-validated platform palette (Meta = cool cobalt/teal; Reddit = warm
    terracotta/amber) locked strictly to platforms; warm charcoal/taupe/stone + violet
    for analytical constructs.
  - Strict interval grammar across all four plates: flat tinted band = Monte Carlo spread;
    capped I-beam = frequentist/cluster 90% CI; dotted run + bar = one-sided 90% UB;
    deterministic non-overlapping platform-colored beeswarm = empirical cell distribution.
  - Strictly DEVELOPMENT caches and workspace-local JSONs. ZERO sealed data contact.
"""
from __future__ import annotations

import json
import logging
import tempfile
import warnings
from pathlib import Path

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import patches as mpatches
from matplotlib import patheffects as pe
from matplotlib import ticker as mticker
from matplotlib import transforms as mtrans
from matplotlib.colors import to_rgb

# =============================================================================
# PATHS
# =============================================================================
ROOT = Path(__file__).resolve().parents[3]
RUN = ROOT / "llm_fitting/runs/2026-11-25_common_model"
OUT_DIR = ROOT / "llm_fitting/figures_substantive_2026-11-27"
SHARED = OUT_DIR / "data"
PDF_DIR = OUT_DIR / "pdf"
PAPER_FIG_DIR = ROOT / "paper/figures"
OUT_DIR.mkdir(parents=True, exist_ok=True)
PDF_DIR.mkdir(parents=True, exist_ok=True)
PAPER_FIG_DIR.mkdir(parents=True, exist_ok=True)

# =============================================================================
# GLYPH-WARNING TRAP
# =============================================================================
GLYPH_PROBLEMS: list[str] = []


class _GlyphTrap(logging.Handler):
    def emit(self, record):
        msg = record.getMessage()
        if "glyph" in msg.lower():
            GLYPH_PROBLEMS.append(msg)


for _name in ("matplotlib", "matplotlib.mathtext", "matplotlib._mathtext",
              "matplotlib.font_manager", "matplotlib.backends.backend_pdf",
              "matplotlib.backends.backend_agg", "matplotlib.text"):
    logging.getLogger(_name).addHandler(_GlyphTrap())
logging.getLogger("fontTools").setLevel(logging.ERROR)

# =============================================================================
# TYPOGRAPHY & COLOR SYSTEM (Warm-Cool Editorial Precision, Print-Legible)
# =============================================================================
FONT = "Helvetica Neue"


def _register_helvetica_neue_faces():
    from matplotlib import font_manager as fm
    try:
        from fontTools.ttLib import TTCollection
    except ImportError:
        return
    src = Path("/System/Library/Fonts/HelveticaNeue.ttc")
    if not src.exists():
        return
    tmp = Path(tempfile.mkdtemp(prefix="hn_faces_"))
    coll = TTCollection(str(src))
    for font in coll.fonts:
        sub = font["name"].getDebugName(2)
        if sub in ("Regular", "Bold", "Italic", "Medium", "Light"):
            p = tmp / f"HelveticaNeue-{sub}.ttf"
            font.save(str(p))
            fm.fontManager.addfont(str(p))


_register_helvetica_neue_faces()
plt.rcParams.update({
    "pdf.fonttype": 42, "ps.fonttype": 42,
    "font.family": [FONT, "Arial"],
    "font.size": 6.5,
    "mathtext.fontset": "custom",
    "mathtext.rm": FONT, "mathtext.it": f"{FONT}:italic",
    "mathtext.bf": f"{FONT}:bold", "mathtext.sf": FONT,
    "mathtext.fallback": "stixsans",
    "axes.linewidth": 0.55, "axes.edgecolor": "#5E5E62",
    "axes.labelcolor": "#262628", "axes.labelsize": 6.4,
    "axes.titlesize": 6.6,
    "xtick.color": "#5E5E62", "ytick.color": "#5E5E62",
    "xtick.labelcolor": "#333336", "ytick.labelcolor": "#333336",
    "xtick.labelsize": 6.0, "ytick.labelsize": 6.0,
    "xtick.major.width": 0.55, "ytick.major.width": 0.55,
    "xtick.minor.width": 0.35, "ytick.minor.width": 0.35,
    "xtick.major.size": 2.4, "ytick.major.size": 2.4,
    "xtick.minor.size": 1.3, "ytick.minor.size": 1.3,
    "xtick.major.pad": 2.0, "ytick.major.pad": 2.0,
    "legend.frameon": False, "legend.fontsize": 6.0,
    "savefig.facecolor": "white", "figure.facecolor": "white",
    "lines.solid_capstyle": "butt",
})

# Print-legible ink hierarchy (upgraded darker tertiary ink so footnotes stay sharp at 17.8 cm)
INK = "#19191B"        # primary ink & 9-parameter model
INK2 = "#3F3F44"       # secondary text & footnotes
INK3 = "#626268"       # quiet descriptors & axis metadata (dark enough for print!)
RULE = "#AEAAA3"       # reference rules
WASH = "#F2EFE9"       # warm evidence-region wash
HAIR = "#E6E2DA"       # hairline gridlines

# Platform identity ONLY: Meta = cool (cobalt, teal), Reddit = warm (terracotta, amber)
C = {"fb": "#2B5C9E", "ig": "#159A84", "rc": "#B8442A", "rs": "#C98A12"}
NAME = {"fb": "Facebook Pages", "ig": "Instagram*",
        "rc": "Reddit Comments", "rs": "Reddit Submissions"}
SHORT = {"fb": "Facebook", "ig": "Instagram*", "rc": "Comments", "rs": "Submissions"}
PANEL = {"fb": "facebook_a", "ig": "instagram_hm",
         "rc": "reddit_comments_ext", "rs": "reddit_submissions_long"}

# Non-platform analytical inks (zero collision with platform hues)
CH_N = "#2B2B30"       # posting volume N
CH_E = "#C5BEB0"       # per-item engagement E
VIOLET = "#6B469B"     # 1-state random-walk family (Fig. 3) / passing wave tint (Fig. 2D)
VIOLET_L = "#9F84C6"
CRIMSON = "#9F1239"    # intermittent absence curtain & rare-shift callout (Fig. 2D)
GRAY_MC = "#CFCAC1"    # neutral Monte Carlo spread band
HALO = [pe.withStroke(linewidth=2.3, foreground="white")]


def tint(hex_color, f):
    r, g, b = to_rgb(hex_color)
    return (r + (1 - r) * f, g + (1 - g) * f, b + (1 - b) * f)


def shade(hex_color, f):
    r, g, b = to_rgb(hex_color)
    return (r * (1 - f), g * (1 - f), b * (1 - f))


def sgn(v, fmt="{:.0f}", suffix=""):
    s = fmt.format(abs(v))
    return ("\u2212" if v < 0 else "+") + s + suffix


# =============================================================================
# ABSOLUTE-INCH LAYOUT CANVAS (7.0 in = 17.8 cm PNAS DOUBLE-COLUMN)
# =============================================================================
W = 7.0


class Canvas:
    def __init__(self, height: float):
        self.H = height
        self.fig = plt.figure(figsize=(W, height))

    def ax(self, left, top, width, height, **kw):
        return self.fig.add_axes([left / W, (self.H - top - height) / self.H,
                                  width / W, height / self.H], **kw)

    def text(self, x, y, s, **kw):
        kw.setdefault("va", "top")
        kw.setdefault("ha", "left")
        kw.setdefault("color", INK)
        return self.fig.text(x / W, (self.H - y) / self.H, s, **kw)

    def hline(self, x0, x1, y, **kw):
        kw.setdefault("color", HAIR)
        kw.setdefault("lw", 0.65)
        self.fig.add_artist(plt.Line2D([x0 / W, x1 / W],
                                       [(self.H - y) / self.H] * 2, **kw))

    def header(self, x, y, letter, title, sub=None):
        self.text(x, y, letter, fontsize=10.5, fontweight="bold", color=INK)
        self.text(x + 0.19, y + 0.012, title, fontsize=7.8, fontweight="bold", color=INK)
        if sub:
            self.text(x + 0.19, y + 0.16, sub, fontsize=6.1, color=INK3, linespacing=1.24)


def clean(ax, left=True, bottom=True):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.spines["left"].set_visible(left)
    ax.spines["bottom"].set_visible(bottom)
    if not left:
        ax.tick_params(left=False, labelleft=False)
    if not bottom:
        ax.tick_params(bottom=False, labelbottom=False)
    ax.set_facecolor("none")


def mc_band(ax, x0, x1, y, h, color, alpha=1.0, z=1, horizontal=True):
    if horizontal:
        r = mpatches.Rectangle((x0, y - h / 2), x1 - x0, h, lw=0,
                               facecolor=color, alpha=alpha, zorder=z)
    else:
        r = mpatches.Rectangle((y - h / 2, x0), h, x1 - x0, lw=0,
                               facecolor=color, alpha=alpha, zorder=z)
    ax.add_patch(r)
    return r


def ci_beam(ax, x0, x1, y, color, cap=0.16, lw=0.80, z=3):
    ax.plot([x0, x1], [y, y], color=color, lw=lw, zorder=z, solid_capstyle="butt")
    for xx in (x0, x1):
        ax.plot([xx, xx], [y - cap / 2, y + cap / 2], color=color, lw=lw, zorder=z)


def ub_run(ax, x_point, x_ub, y, color, cap=0.30, z=3):
    ax.plot([x_point, x_ub], [y, y], color=color, lw=0.85, ls=(0, (1.1, 1.2)), zorder=z)
    ax.plot([x_ub, x_ub], [y - cap / 2, y + cap / 2], color=color, lw=0.95, zorder=z,
            solid_capstyle="butt")


def row_label(ax, y, s, dx=-0.05, **kw):
    tr = mtrans.blended_transform_factory(ax.transAxes, ax.transData)
    kw.setdefault("fontsize", 6.2)
    kw.setdefault("color", INK)
    kw.setdefault("ha", "right")
    kw.setdefault("va", "center")
    return ax.text(dx, y, s, transform=tr, **kw)


def chip(cv, x, y, w, h, fc, ec="none", hatch=None, lw=0.0):
    cv.fig.patches.append(mpatches.Rectangle(
        (x / W, (cv.H - y - h) / cv.H), w / W, h / cv.H,
        transform=cv.fig.transFigure, facecolor=fc, edgecolor=ec, hatch=hatch, lw=lw))


def mk(cv, x, y, marker="o", ms=4.2, mfc=INK2, mec=None, mew=0.85):
    cv.fig.add_artist(plt.Line2D([x / W], [(cv.H - y) / cv.H], marker=marker,
                                 ms=ms, mfc=mfc, mec=mec or mfc, mew=mew,
                                 ls="none", transform=cv.fig.transFigure))


def key_ci(cv, x, y, w=0.16, color=INK2):
    yy = (cv.H - y) / cv.H
    cap = 0.045 / cv.H
    for xs, ys in (([x / W, (x + w) / W], [yy, yy]),
                   ([x / W] * 2, [yy - cap, yy + cap]),
                   ([(x + w) / W] * 2, [yy - cap, yy + cap])):
        cv.fig.add_artist(plt.Line2D(xs, ys, color=color, lw=0.8, transform=cv.fig.transFigure))


def key_ub(cv, x, y, w=0.16, color=INK2):
    yy = (cv.H - y) / cv.H
    cap = 0.06 / cv.H
    cv.fig.add_artist(plt.Line2D([x / W, (x + w) / W], [yy, yy], color=color,
                                 lw=0.85, ls=(0, (1.1, 1.2)), transform=cv.fig.transFigure))
    cv.fig.add_artist(plt.Line2D([(x + w) / W] * 2, [yy - cap, yy + cap],
                                 color=color, lw=0.95, transform=cv.fig.transFigure))


def log_ticks(ax, axis, vals, labels):
    a = ax.xaxis if axis == "x" else ax.yaxis
    a.set_major_locator(mticker.FixedLocator(vals))
    a.set_major_formatter(mticker.FixedFormatter(labels))
    a.set_minor_locator(mticker.NullLocator())


def footnote(cv, y, s):
    cv.text(0.06, y, s, fontsize=5.95, color=INK2, linespacing=1.32)


def deterministic_beeswarm(y_vals: np.ndarray, x_center: float,
                           radius_x: float = 0.044, radius_y: float = 0.024,
                           max_dx: float = 0.36) -> np.ndarray:
    """Collision-free deterministic beeswarm offsets (Wilkinson/elliptical packing)."""
    order = np.argsort(y_vals)
    xs = np.zeros(len(y_vals), dtype=float)
    placed: list[tuple[float, float]] = []
    steps = [0.0]
    for k in range(1, 30):
        steps.append(k * radius_x)
        steps.append(-k * radius_x)
    for idx in order:
        yv = float(y_vals[idx])
        chosen = 0.0
        for dx in steps:
            if abs(dx) > max_dx:
                continue
            xc = x_center + dx
            ok = True
            for px, py in placed:
                if abs(py - yv) < radius_y * 1.05:
                    if ((xc - px) / radius_x) ** 2 + ((yv - py) / radius_y) ** 2 < 0.92:
                        ok = False
                        break
            if ok:
                chosen = dx
                break
        else:
            chosen = max_dx if (len(placed) % 2 == 0) else -max_dx
        xs[idx] = x_center + chosen
        placed.append((xs[idx], yv))
    return xs


def save_fig(fig, stem: str):
    png_path = OUT_DIR / f"{stem}.png"
    pdf_path = PDF_DIR / f"{stem}.pdf"
    paper_pdf = PAPER_FIG_DIR / f"{stem}.pdf"
    fig.savefig(png_path, dpi=300)
    fig.savefig(pdf_path)
    fig.savefig(paper_pdf)
    plt.close(fig)
    print(f"Saved {png_path} (+ PDF & paper/figures PDF)")


# =============================================================================
# LOAD SHARED DEVELOPMENT DATA
# =============================================================================
def _load(p):
    with open(p) as fh:
        return json.load(fh)


CURVES = _load(SHARED / "blockwise_rank_size_curves.json")
CACHE = _load(SHARED / "viz_ensemble_cache.json")
GOLD = _load(RUN / "round6_meta/final_bench/candidate_gold_benchmark_results.json")
TRACKA = _load(RUN / "fable_v2/trackA_gate/g1_quick.json")
PG1 = _load(RUN / "round10_council/parsimony_g1_results.json")
PG2 = _load(RUN / "round10_council/parsimony_g2_results.json")
PCOMBO = _load(RUN / "round10_council/parsimony_combo_results.json")
SCREEN3 = _load(RUN / "round10_council/screen3_results.json")
RIVAL = _load(RUN / "rival_models_2026-12-10/rival_g2_results.json")
COMP = _load(RUN / "rival_models_2026-12-10/companion_g2_results.json")

TAIL = {
    "rs": {1: 4.28, 4: 4.24, 13: 3.57, 26: 2.95, 52: 2.34},
    "fb": {1: 2.46, 4: 2.15, 13: 1.90, 26: 1.74, 52: 1.58},
    "rc": {1: 2.33, 4: 2.28, 13: 2.25, 26: 2.15, 52: 1.98},
    "ig": {1: 1.99, 4: 1.88, 13: 1.79, 26: 1.71},
}
TAIL_SIM = {"rs": (1.68, 1.11, 52), "fb": (1.59, 1.12, 52),
            "rc": (1.48, 1.13, 52), "ig": (1.58, 1.40, 26)}
GAMMA = {
    "rc": ((0.065, 0.046, 0.088), (0.042, 0.015, 0.069), 140),
    "rs": ((0.078, 0.033, 0.138), (0.120, 0.085, 0.179), 25),
    "fb": ((0.187, 0.067, 0.395), (0.072, -0.035, 0.250), 3),
}
TEMPER = {
    "fb": (3.32, 0.648, 0.269), "ig": (3.33, 0.648, 0.254),
    "rc": (3.85, 0.682, 0.319), "rs": (2.85, 0.621, 0.290),
}
VARSHARE = {"fb": (27.3, 73.7), "ig": (21.8, 62.6), "rc": (76.6, 5.0), "rs": (64.6, 26.5)}
D_CI_RECORDED = {"fb": (-0.01, 0.08), "ig": (-0.12, -0.05), "rc": (0.08, 0.19), "rs": (0.15, 0.28)}
BLOCKW = {"fb": 26, "ig": 13, "rc": 52, "rs": 52}
WINDOW_A = {"fb": 26, "ig": 16, "rc": 52, "rs": 52}


def _quarter_keys(panel):
    keys = sorted(PG1["panels"][panel]["emp"]["turnover"], key=int)
    return keys[1], keys[-1]


# =============================================================================
# FIGURE 1: Macro-Stability vs. Micro-Churn, Tufte Exit Table, Tails & Shortfall
# =============================================================================
def make_fig1():
    cv = Canvas(6.48)

    # --- Panel A (Opus 3/3 winner): 1x-10,000x rank-size curves + real micro-churn ---
    cv.header(0.06, 0.08, "A",
              "The ladder holds its shape while its rungs change hands",
              "Left: consecutive block rank\u2013size curves overlaid (light = earliest, dark = latest), shared scale.\n"
              "Right: who stands on the rungs \u2014 19 real Reddit Submissions communities, 4-week median rank, 2019\u20132022.")

    pos = {"rc": (0.68, 0.76), "rs": (2.12, 0.76),
           "fb": (0.68, 1.80), "ig": (2.12, 1.80)}
    blk = {"fb": "three 26-wk blocks", "ig": "four 13-wk blocks",
           "rc": "four 52-wk blocks", "rs": "four 52-wk blocks"}
    Kv = {"fb": "3,500", "ig": "10,000", "rc": "12,500", "rs": "5,000"}
    for k, (lx, ty) in pos.items():
        ax = cv.ax(lx, ty, 1.14, 0.80)
        clean(ax)
        cdat = CURVES[PANEL[k]]
        rr = np.asarray(cdat["rel_rank"])
        blocks = cdat["blocks_log_above_K"]
        nb = len(blocks)
        for i, b in enumerate(blocks):
            f = 0.65 * (1 - i / max(nb - 1, 1))
            ax.plot(rr, np.exp(np.asarray(b)), color=tint(C[k], f), lw=0.95,
                    solid_joinstyle="round", zorder=3 + i)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlim(6e-5, 1.2)
        ax.set_ylim(0.7, 4e5)
        log_ticks(ax, "x", [1e-4, 1e-2, 1], ["0.01%", "1%", "100%"])
        log_ticks(ax, "y", [1, 1e2, 1e4], ["1\u00d7", "100\u00d7", "10,000\u00d7"])
        for yy in [1e2, 1e4]:
            ax.axhline(yy, color=HAIR, lw=0.45, zorder=0)
        if lx > 1:
            ax.tick_params(labelleft=False)
        if ty < 1:
            ax.tick_params(labelbottom=False)
        ax.text(0.99, 1.0, NAME[k], transform=ax.transAxes, ha="right",
                va="top", fontsize=6.3, fontweight="bold", color=INK)
        ax.text(0.99, 0.87, f"K = {Kv[k]}\n{blk[k]}", transform=ax.transAxes,
                ha="right", va="top", fontsize=5.7, color=INK3, linespacing=1.12,
                path_effects=HALO, zorder=10)
        if k == "rc":
            top = np.exp(cdat["blocks_log_above_K"][0][0])
            ax.annotate("#1 draws \u2248160,000\u00d7\nthe activity of rank K",
                        xy=(rr[0] * 1.1, top * 0.8), xytext=(1.1e-4, 4.0),
                        fontsize=5.8, color=INK2, va="center",
                        arrowprops=dict(arrowstyle="-", color=INK3, lw=0.5, shrinkA=1, shrinkB=1))
    cv.text(0.10, 1.68, "Weekly activity \u00f7 activity at rank K", rotation=90,
            va="center", ha="left", fontsize=6.4, color=INK2)
    cv.text(1.96, 2.80, "Rank \u00f7 K (log scale)", ha="center", fontsize=6.4, color=INK2)

    # A-right: individual real Submissions rank paths
    mc = CACHE["micro_churn"]["reddit_submissions_long"]
    wk = np.asarray(mc["weeks"], float)
    yr = 2019 + wk / 52.18

    def _arr(v):
        return np.array([np.nan if x is None else x for x in v], float)

    axr = cv.ax(3.96, 0.76, 2.24, 1.84)
    clean(axr)
    for b in mc["background"]:
        axr.plot(yr, _arr(b), color="#CFCAC1", lw=0.5, zorder=2)
    sp, fl, mm = _arr(mc["shitposting"]), _arr(mc["faller"]), _arr(mc["memes"])
    axr.plot(yr, fl, color=shade(C["rs"], 0.36), lw=1.1, zorder=4)
    axr.plot(yr, sp, color=C["rs"], lw=1.85, zorder=5)
    axr.plot(yr, mm, color=INK, lw=1.45, zorder=6)
    axr.set_yscale("log")
    axr.set_ylim(5600, 0.82)
    log_ticks(axr, "y", [1, 10, 100, 1000, 5000], ["#1", "#10", "#100", "#1,000", "#5,000"])
    axr.xaxis.set_major_locator(mticker.FixedLocator([2019, 2020, 2021, 2022, 2023]))
    axr.xaxis.set_major_formatter(mticker.NullFormatter())
    axr.xaxis.set_minor_locator(mticker.FixedLocator([2019.5, 2020.5, 2021.5, 2022.5]))
    axr.xaxis.set_minor_formatter(mticker.FixedFormatter(["2019", "2020", "2021", "2022"]))
    axr.tick_params(axis="x", which="minor", length=0, labelsize=6.0, labelcolor=INK2, pad=3)
    axr.set_xlim(2019, 2023.0)
    for yy in [10, 100, 1000]:
        axr.axhline(yy, color=HAIR, lw=0.45, zorder=0)
    axr.axhline(5000, color=INK3, lw=0.55, ls=(0, (2, 2)), zorder=1)
    axr.set_ylabel("Weekly rank (log scale)")
    i0 = np.where(~np.isnan(sp))[0][0]
    axr.text(2021.18, 300, "r/shitposting", color=INK, fontsize=6.3,
             fontweight="bold", ha="left", va="bottom", path_effects=HALO, zorder=8)
    # Reconciled rank note: exact 4-wk starting rank #4,951 -> #2 (#4,787 in 2019 annual table)
    axr.text(2021.18, 300, f"#{sp[i0]:,.0f} \u2192 #{np.nanmin(sp):.0f}\n(4-wk median)",
             color=INK2, fontsize=5.7, ha="left", va="top", path_effects=HALO, zorder=8, linespacing=1.1)
    axr.text(2019.30, 1.32, "r/memes holds #1", color=INK, fontsize=6.3,
             fontweight="bold", va="top", path_effects=HALO, zorder=8)
    axr.text(2023.07, fl[-1] * 1.05, "2019\u201320\ntop-15 slides\nto #93",
             color=INK2, fontsize=5.8, va="center", ha="left", linespacing=1.1)
    axr.text(2023.07, 1900, "16 more\n(grey)", color=INK3, fontsize=5.8,
             va="center", ha="left", linespacing=1.1)
    axr.text(2023.07, 5000, "= K", color=INK3, fontsize=5.8, va="center")

    # --- Panel B (Astra Tuftean table-graphic + subtle proportional exit-rate sparks!) ---
    T2 = 3.12
    cv.hline(0.06, 6.94, T2 - 0.12)
    rows = ["fb", "ig", "rc", "rs"]
    cv.header(0.06, T2, "B", "Most exits are overtakes",
              "Status of established outlets the week\nafter leaving top K (% of exits)")

    # Crisp Tufte table columns
    tx_plat, tx_bel, tx_ret, tx_oth, tx_rt = 0.08, 1.24, 1.66, 2.00, 2.12
    hy = T2 + 0.56
    cv.text(tx_bel, hy, "Below K\u00b9", fontsize=5.8, fontweight="bold", color=INK2, ha="right")
    cv.text(tx_ret, hy, "Return\u00b2", fontsize=5.8, fontweight="bold", color=INK2, ha="right")
    cv.text(tx_oth, hy, "Other", fontsize=5.8, fontweight="bold", color=INK2, ha="right")
    cv.text(tx_rt, hy, "Exit/wk", fontsize=5.8, fontweight="bold", color=INK2, ha="left")
    cv.hline(0.08, 2.66, hy + 0.16, color=RULE, lw=0.6)

    # Mini proportional rate bar axis aligned directly to table rows
    ax_rt = cv.ax(tx_rt, hy + 0.24, 0.36, 1.28)
    clean(ax_rt, left=False, bottom=False)
    ax_rt.set_xlim(0, 15.5)
    ax_rt.set_ylim(-3.5, 0.5)

    for i, k in enumerate(rows):
        e = GOLD["panels"][PANEL[k]]["emp"]
        imm = 100 * e["dep_imm_cross_frac"]
        ret = 100 * e["dep_return13_frac"]
        oth = max(0.0, 100 - imm - ret)
        rate = 100 * e["dep_rate"]
        ry = hy + 0.34 + i * 0.32
        # Subtle platform dot + name
        mk(cv, tx_plat + 0.04, ry + 0.045, marker="o", ms=4.2, mfc=C[k], mec=C[k])
        cv.text(tx_plat + 0.12, ry - 0.01, SHORT[k], fontsize=6.2, fontweight="bold", color=INK)
        cv.text(tx_bel, ry - 0.01, f"{imm:.1f}%", fontsize=6.3, fontweight="bold",
                color=C[k] if k != "ig" else INK, ha="right")
        cv.text(tx_ret, ry - 0.01, f"{ret:.1f}%", fontsize=6.1,
                fontweight="bold" if k == "ig" else "normal",
                color=C[k] if k == "ig" else INK2, ha="right")
        cv.text(tx_oth, ry - 0.01, f"{oth:.1f}%", fontsize=5.9, color=INK3, ha="right")
        # Proportional weekly exit-rate mini-bar + value
        ax_rt.add_patch(mpatches.Rectangle((0, -i - 0.16), rate, 0.32, lw=0, facecolor=tint(C[k], 0.22)))
        ax_rt.text(rate + 0.8, -i, f"{rate:.1f}%", va="center", ha="left", fontsize=5.9,
                   fontweight="bold" if k == "ig" else "normal", color=INK)

    cv.hline(0.08, 2.66, hy + 1.54, color=HAIR, lw=0.55)
    cv.text(0.08, hy + 1.62, "\u00b9Active below K next week.  \u00b2Absent 1 wk, back \u226413 wk.\n"
            "Bars at right show proportional weekly exit rate.",
            fontsize=5.8, color=INK2, linespacing=1.25)

    # --- Panel C (Opus honest hollow smooth-sim endpoints + accurate subtitle!) ---
    xC = 2.84
    cv.header(xC, T2, "C", "Big moves stay heavy-tailed to 52 wk",
              r"Var$(\Delta_h X)$ / (IQR/1.349)$^2$ (Gaussian = 1); 52 wk on"
              "\nFB/Reddit (1.58\u20132.34\u00d7), 26 wk on IG* (1.71\u00d7).")
    axc = cv.ax(xC + 0.30, T2 + 0.64, 1.18, 1.46)
    clean(axc)
    axc.axvspan(13, 52, color=WASH, lw=0, zorder=0)
    axc.text(26, 4.62, "primary\nevidence", fontsize=5.7, color=INK2,
             ha="center", va="top", linespacing=1.1)
    axc.axhline(1.0, color=INK3, lw=0.65, ls=(0, (3, 2)), zorder=1)
    for k in ["rs", "rc", "fb", "ig"]:
        hs = sorted(TAIL[k])
        vs = [TAIL[k][hh] for hh in hs]
        axc.plot(hs, vs, color=C[k], lw=1.35, zorder=4, solid_joinstyle="round")
        axc.scatter(hs, vs, s=10, color=C[k], zorder=5, lw=0)
        s1, sL, hL = TAIL_SIM[k]
        axc.scatter([1, hL], [s1, sL], s=14, facecolor="white",
                    edgecolor=C[k], lw=0.85, zorder=6)
    yo = {"rs": (2.34, "Submissions 2.34\u00d7"), "rc": (2.02, "Comments 1.98\u00d7"),
          "ig": (1.79, "Instagram* 1.71\u00d7"), "fb": (1.56, "Facebook 1.58\u00d7")}
    for k, (yy, s) in yo.items():
        axc.text(60, yy, s, fontsize=5.85, color=INK, va="center")
    axc.text(60, 1.12, "smooth sims\n1.11\u20131.13", fontsize=5.7, color=INK2,
             va="center", linespacing=1.1)
    axc.set_xscale("log")
    axc.set_yscale("log", base=2)
    axc.set_xlim(0.85, 58)
    axc.set_ylim(0.95, 4.75)
    log_ticks(axc, "x", [1, 4, 13, 26, 52], ["1", "4", "13", "26", "52"])
    log_ticks(axc, "y", [1, 1.5, 2, 3, 4], ["1\u00d7", "1.5\u00d7", "2\u00d7", "3\u00d7", "4\u00d7"])
    axc.set_xlabel("Horizon h, weeks (log scale)")
    axc.scatter([2.2], [1.37], s=10, color=INK2, lw=0, zorder=7)
    axc.text(2.55, 1.37, "observed", fontsize=5.7, color=INK2, va="center")
    axc.scatter([2.2], [1.22], s=14, facecolor="white", edgecolor=INK2, lw=0.85, zorder=7)
    axc.text(2.55, 1.22, "smooth sim.", fontsize=5.6, color=INK2, va="center")
    axc.text(1.06, 1.015, "Gaussian", fontsize=5.7, color=INK3, va="bottom")

    # --- Panel D (Opus clean exit-ratio panel with explicit labels & print-legible key!) ---
    xD = 5.14
    cv.header(xD, T2, "D", "Typical-move fits starve exits",
              "Simulated \u00f7 observed weekly\ntop-K exits (log scale)")
    axd = cv.ax(xD + 0.66, T2 + 0.64, 1.12, 1.46)
    clean(axd, left=False)
    for i, k in enumerate(rows):
        obs = GOLD["panels"][PANEL[k]]["emp"]["dep_rate"]
        ta = TRACKA[PANEL[k]]["S2"]["g1"]["dep_rate"]
        p4 = PG1["panels"][PANEL[k]]["arms"]["P4_m3_9sc"]["agg"]["dep_rate"]
        y = -i
        yA, yP = y + 0.16, y - 0.17
        mc_band(axd, ta["q05"] / obs, ta["q95"] / obs, yA, 0.22, GRAY_MC)
        axd.scatter([ta["mean"] / obs], [yA], marker="x", s=12, color=INK2, lw=0.9, zorder=4)
        mc_band(axd, p4["q05"] / obs, p4["q95"] / obs, yP, 0.22, tint(C[k], 0.50))
        axd.scatter([p4["mean"] / obs], [yP], s=13, color=C[k], lw=0, zorder=4)
        short = 100 * (ta["mean"] / obs - 1)
        axd.text(ta["q05"] / obs / 1.08, yA, sgn(short, suffix="%"),
                 fontsize=5.8, color=INK2, ha="right", va="center")
        row_label(axd, y, SHORT[k], dx=-0.04)
    axd.axvline(1.0, color=INK, lw=0.65, zorder=2)
    axd.set_xscale("log", base=2)
    axd.set_xlim(0.155, 2.1)
    axd.set_ylim(-3.5, 0.5)
    log_ticks(axd, "x", [0.25, 0.5, 1, 2], ["\u00bc\u00d7", "\u00bd\u00d7", "1\u00d7", "2\u00d7"])
    axd.text(1.06, 0.5, "observed", fontsize=5.8, color=INK2, va="center")
    axd.set_xlabel("Simulated \u00f7 observed")
    ky = T2 + 2.50
    chip(cv, xD + 0.04, ky - 0.01, 0.16, 0.08, GRAY_MC)
    cv.text(xD + 0.24, ky - 0.03, "\u00d7 typical-movement fit (Track A):\nmean \u00b7 5\u201395% of 6 seeds",
            fontsize=5.8, color=INK2, linespacing=1.16)
    chip(cv, xD + 0.04, ky + 0.29, 0.16, 0.08, tint(INK2, 0.50))
    cv.text(xD + 0.24, ky + 0.27, "\u25cf 9-parameter model (P4):\nmean \u00b7 90% of 20 seeds",
            fontsize=5.8, color=INK2, linespacing=1.16)

    footnote(cv, cv.H - 0.34,
             "*Instagram is query-censored (negative control) and analysed only via the \u00a72z-c censoring apparatus (ends at 26 wk in C; P4 reaches 0.74\u00d7 exits in D).\n"
             "Interval grammar: flat shaded bands show Monte Carlo simulation spreads across seeds, not sampling intervals.")
    save_fig(cv.fig, "fig1_paradox_overtaking_tails")


# =============================================================================
# FIGURE 2: Portfolio Test, Equal-Height Slopegraphs, Volatility Trait & Model
# =============================================================================
def make_fig2():
    cv = Canvas(7.12)

    # --- Panel A (Opus human-scale Portfolio Test!) ---
    cv.header(0.06, 0.08, "A", "Bigger communities are barely calmer",
              "Portfolio test: how fast proportional volatility shrinks with size\n"
              "(\u03b3 = 0.5 for independent items; \u03b3 = 0 if a community moves as one)")
    ax = cv.ax(1.20, 0.88, 1.84, 1.42)
    clean(ax, left=False)
    for i, k in enumerate(["rc", "rs", "fb"]):
        y = -i
        (gN, nlo, nhi), (gE, elo, ehi), rng_ = GAMMA[k]
        col = C[k] if k != "fb" else tint(C[k], 0.42)
        ci_beam(ax, nlo, nhi, y + 0.18, col, cap=0.14)
        ci_beam(ax, elo, ehi, y - 0.18, col, cap=0.14)
        ax.scatter([gN], [y + 0.18], s=22, color=col, zorder=5, lw=0)
        ax.scatter([gE], [y - 0.18], s=22, facecolor="white", edgecolor=col, lw=0.95, zorder=5)
        nm = NAME[k] + ("\u2020" if k == "fb" else "")
        row_label(ax, y + 0.12, nm, dx=-0.04, fontweight="bold")
        row_label(ax, y - 0.21, f"items span {rng_}\u00d7" + (" (quarterly)" if k == "fb" else ""),
                  dx=-0.04, color=INK3, fontsize=5.8)
    for xv in (0.0, 0.5):
        ax.axvline(xv, color=RULE, lw=0.7, zorder=0)
    ax.text(0.0, 0.62, "no diversification", fontsize=5.8, color=INK2, ha="center", va="bottom")
    ax.text(0.5, 0.62, "independent posts", fontsize=5.8, color=INK2, ha="center", va="bottom")
    a_val = 140 ** GAMMA["rc"][0][0]
    b_val = 140 ** 0.5
    ax.text(0.222, -0.55,
            f"Comments: 140\u00d7 bigger,\nonly {a_val:.1f}\u00d7 calmer \u2014\nnot the "
            f"{b_val:.0f}\u00d7 of\nindependent posts",
            fontsize=6.0, color=INK, ha="left", va="center", linespacing=1.22, fontweight="medium")
    ax.set_xlim(-0.07, 0.56)
    ax.set_ylim(-2.5, 0.62)
    ax.xaxis.set_major_locator(mticker.FixedLocator([0, 0.1, 0.2, 0.3, 0.4, 0.5]))
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: "0" if abs(v) < 1e-9 else f"{v:.1f}"))
    ax.set_xlabel("Volatility-scaling exponent \u03b3")
    ky = 2.72
    mk(cv, 0.26, ky + 0.048)
    cv.text(0.35, ky, r"$\gamma_N$ item count", fontsize=5.9, color=INK2)
    mk(cv, 1.15, ky + 0.048, mfc="white", mec=INK2)
    cv.text(1.24, ky, r"$\gamma_E$ engagement / item", fontsize=5.9, color=INK2)
    key_ci(cv, 2.40, ky + 0.048)
    cv.text(2.60, ky, "90% CI", fontsize=5.9, color=INK2)
    cv.text(0.22, ky + 0.16, "\u2020Facebook spans only a 3\u00d7 post-count range (Reddit 25\u2013140\u00d7); shown muted.",
            fontsize=5.8, color=INK3)

    # --- Panel B (Opus equal-18-pp slopegraphs + accurate non-overgeneralizing headline!) ---
    xB = 3.28
    cv.header(xB, 0.08, "B", "Head turns over faster on Facebook & Comments",
              "Block replacement, top K/64 (head) vs. K/2 (body), each panel within its\n"
              "own period; flat bands = 9-parameter model, 90% of 20 seeds")
    left0, fw, stride = 3.62, 0.50, 0.84
    for j, k in enumerate(["fb", "ig", "rc", "rs"]):
        axf = cv.ax(left0 + j * stride, 0.99, fw, 1.08)
        clean(axf)
        hk, bk = _quarter_keys(PANEL[k])
        emp = PG1["panels"][PANEL[k]]["emp"]["turnover"]
        sim = PG1["panels"][PANEL[k]]["arms"]["P4_m3_9sc"]["agg"]["turnover"]
        oh, ob = 100 * emp[hk], 100 * emp[bk]
        for xx, key in ((0, hk), (1, bk)):
            mc_band(axf, 100 * sim[key]["q05"], 100 * sim[key]["q95"], xx,
                    0.38, tint(C[k], 0.60), horizontal=False)
        axf.plot([0, 1], [oh, ob], color=C[k], lw=1.0, zorder=4)
        axf.scatter([0], [oh], s=23, color=C[k], lw=0, zorder=5)
        axf.scatter([1], [ob], s=23, facecolor="white", edgecolor=C[k], lw=1.0, zorder=5)
        up = oh >= ob
        axf.text(0.0, oh + (1.35 if up else -1.35), f"{oh:.0f}", fontsize=5.9,
                 color=INK, ha="center", va="bottom" if up else "top", fontweight="bold")
        axf.text(1.26, ob, f"{ob:.0f}", fontsize=5.9, color=INK, ha="left", va="center")
        vals = [oh, ob, 100 * sim[hk]["q05"], 100 * sim[hk]["q95"],
                100 * sim[bk]["q05"], 100 * sim[bk]["q95"]]
        mid = 0.5 * (min(vals) + max(vals))
        span = 18.0
        axf.set_ylim(mid - span / 2, mid + span / 2)
        axf.set_xlim(-0.55, 1.55)
        axf.yaxis.set_major_locator(mticker.MultipleLocator(5))
        axf.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:.0f}%"))
        axf.xaxis.set_major_locator(mticker.FixedLocator([0, 1]))
        axf.xaxis.set_major_formatter(mticker.FixedFormatter(["head", "body"]))
        axf.text(0.5, 1.14, SHORT[k], transform=axf.transAxes, ha="center",
                 va="bottom", fontsize=6.3, fontweight="bold", color=INK)
        axf.text(0.5, 1.12, f"per {BLOCKW[k]}-wk block", transform=axf.transAxes,
                 ha="center", va="top", fontsize=5.7, color=INK3)
    cv.text(3.62, 2.27, "Every facet spans exactly 18 pp, so slopes compare; levels do not (periods differ).",
            fontsize=5.8, color=INK3)
    # Counterfactual strip
    cv.text(3.62, 2.49, "Submissions paired counterfactual: swapping in the observed (flatter-head) ladder",
            fontsize=5.95, color=INK)
    cv.text(3.62, 2.62, "raises head \u2212 body turnover by +6.1 pp", fontsize=6.0,
            color=INK, fontweight="bold")
    axs = cv.ax(3.62, 2.82, 2.02, 0.21)
    clean(axs, left=False)
    mc_band(axs, 3.1, 9.1, 0, 0.80, tint(C["rs"], 0.52))
    axs.scatter([6.1], [0], s=22, color=C["rs"], lw=0, zorder=5)
    axs.axvline(0, color=INK3, lw=0.65)
    axs.set_xlim(-0.5, 10.5)
    axs.set_ylim(-0.6, 0.6)
    axs.xaxis.set_major_locator(mticker.FixedLocator([0, 3, 6, 9]))
    axs.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: "0" if v == 0 else f"+{v:.0f} pp"))
    cv.text(5.74, 2.81, "5th\u201395th pct. across\n20 paired seeds\n(Monte Carlo spread,\nnot a sampling CI)",
            fontsize=5.7, color=INK2, linespacing=1.14)

    # --- Panel C (Opus + Astra bold multipliers Volatility Temperament!) ---
    T2 = 3.44
    cv.hline(0.06, 6.94, T2 - 0.12)
    cv.header(0.06, T2, "C", "Every outlet has a lasting temperament",
              "Within fixed rank tiers, outlets split into thirds by first-half\n"
              "volatility; next half-year compared out of sample")
    rows = ["fb", "ig", "rc", "rs"]
    axv = cv.ax(1.02, T2 + 0.74, 0.90, 1.42)
    clean(axv, left=False)
    axr = cv.ax(2.14, T2 + 0.74, 0.92, 1.42)
    clean(axr, left=False)
    for i, k in enumerate(rows):
        vr, rsh, rmiss = TEMPER[k]
        y = -i
        axv.plot([1, vr], [y, y], color=tint(C[k], 0.35), lw=1.25, zorder=3)
        axv.scatter([vr], [y], s=24, color=C[k], lw=0, zorder=5)
        axv.text(vr * 1.10, y, f"{vr:.2f}\u00d7", fontsize=6.2, fontweight="bold", color=C[k], va="center")
        row_label(axv, y, NAME[k], dx=-0.05)
        axr.plot([rmiss, rsh], [y, y], color=HAIR, lw=0.85, zorder=2)
        axr.scatter([rsh], [y], s=23, color=C[k], lw=0, zorder=5)
        axr.scatter([rmiss], [y], s=21, marker="D", facecolor="white", edgecolor=C[k], lw=0.95, zorder=5)
        axr.text(rsh + 0.04, y, f"{rsh:.2f}", fontsize=5.9, fontweight="bold", color=INK, va="center")
        axr.text(rmiss - 0.05, y, f"{rmiss:.2f}", fontsize=5.8, color=INK2, va="center", ha="right")
    axv.set_xscale("log", base=2)
    axv.set_xlim(0.94, 6.2)
    log_ticks(axv, "x", [1, 2, 4], ["1\u00d7", "2\u00d7", "4\u00d7"])
    axv.set_ylim(-3.55, 0.6)
    axv.axvline(1, color=RULE, lw=0.65, zorder=0)
    axv.set_xlabel("Volatile \u00f7 quiet third,\nnext-half weekly var. (log)", labelpad=2)
    axr.set_xlim(0, 0.85)
    axr.set_ylim(-3.55, 0.6)
    axr.xaxis.set_major_locator(mticker.FixedLocator([0, 0.2, 0.4, 0.6, 0.8]))
    axr.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: "0" if v == 0 else f"{v:.1f}"))
    axr.set_xlabel("Correlation r", labelpad=2)
    ky = T2 + 2.58
    mk(cv, 0.28, ky + 0.048)
    cv.text(0.36, ky, "split-half volatility correlation (outlet with itself)", fontsize=5.8, color=INK2)
    mk(cv, 0.28, ky + 0.175, marker="D", ms=3.8, mfc="white", mec=INK2)
    cv.text(0.36, ky + 0.13, "past volatility vs. size of 13-week forecast miss", fontsize=5.8, color=INK2)
    cv.text(0.24, ky + 0.27, r"Poisson placebo (true $s_{\rm vol}=0$): est. $s_{\rm vol}=0.00\text{–}0.04$ vs. empirical $0.69\text{–}0.76$.",
            fontsize=5.65, color=INK3)

    # --- Panel D (Dream Hybrid: Antigravity crimson absence curtains + violet shaded wave + Opus 2+2+2+1+2=9!) ---
    xD = 3.28
    cv.header(xD, T2, "D", "Five modules, nine estimated parameters",
              "Illustrative simulated outlet (seeded, not data); all four traces\n"
              "share one vertical scale; crimson curtains mark temporary absence")
    rng = np.random.default_rng(20261210)
    T = 104
    t = np.arange(T)
    L = np.cumsum(rng.normal(0, 0.032, T))
    L[62:] += 0.55
    phi = 0.84
    xi = np.zeros(T)
    for i in range(1, T):
        xi[i] = phi * xi[i - 1] + rng.normal(0, 0.22 * np.sqrt(1 - phi ** 2))
    xi[30:44] += 0.28 * np.sin(np.linspace(0, np.pi, 14))
    eps = rng.normal(0, 0.10, T)
    eps[[17, 51, 89]] += [0.32, -0.26, 0.30]
    X = L + xi + eps
    absent = np.zeros(T, bool)
    absent[[23, 24, 25, 79, 80]] = True
    Xo = np.where(absent, np.nan, X)
    L = L - L[0]

    comps = [("X", Xo - Xo[0]), ("L", L), ("xi", xi), ("eps", eps)]
    rngs = {}
    for nm, v in comps:
        lo, hi = np.nanmin(v), np.nanmax(v)
        pad = 0.08 * (hi - lo)
        rngs[nm] = (lo - pad, hi + pad)
    total_h, gap = 1.94, 0.06
    upi = sum(r[1] - r[0] for r in rngs.values()) / (total_h - 3 * gap)
    x0, wD = 4.26, 1.66
    top = T2 + 0.64
    labels = {"X": ("Observed", r"$X_t$"), "L": ("= Lasting level", r"$L_t$"),
              "xi": ("+ Passing wave", r"$\xi_t$"), "eps": ("+ 1-week burst", r"$\varepsilon_t$")}
    axes = {}
    for nm, v in comps:
        lo, hi = rngs[nm]
        hgt = (hi - lo) / upi
        a = cv.ax(x0, top, wD, hgt)
        clean(a, left=False, bottom=False)
        a.set_xlim(-1, T)
        a.set_ylim(lo, hi)
        # Soft translucent crimson absence curtains dropping cleanly through every latent layer!
        for s0, s1 in ((22.5, 25.5), (78.5, 80.5)):
            a.axvspan(s0, s1, facecolor=CRIMSON, alpha=0.09, lw=0, zorder=0)
            a.axvline(s0, color=CRIMSON, lw=0.45, ls=":", alpha=0.45, zorder=1)
            a.axvline(s1, color=CRIMSON, lw=0.45, ls=":", alpha=0.45, zorder=1)
        if nm == "X":
            a.plot(t, v, color=INK, lw=1.0, zorder=3)
        elif nm == "L":
            a.plot(t, v, color=INK, lw=1.3, zorder=3)
            a.scatter([62], [v[62]], s=15, color=CRIMSON, zorder=5)
            a.annotate("rare lasting shift", xy=(61.5, v[62] - 0.14), xytext=(46, v[62] + 0.04),
                       fontsize=5.7, color=CRIMSON, fontweight="bold", ha="right", va="center",
                       arrowprops=dict(arrowstyle="-", lw=0.55, color=CRIMSON))
        elif nm == "xi":
            a.fill_between(t, 0, v, color=VIOLET, alpha=0.18, lw=0, zorder=2)
            a.plot(t, v, color=VIOLET, lw=0.95, zorder=3)
            a.axhline(0, color=RULE, lw=0.45, zorder=1)
        else:
            a.vlines(t, 0, v, color="#7C7A75", lw=0.85, zorder=3)
            a.axhline(0, color=RULE, lw=0.45, zorder=1)
        tl, sym = labels[nm]
        a.text(-0.03, 0.5, tl + " " + sym, transform=a.transAxes, ha="right",
               va="center", fontsize=6.0, color=INK, fontweight="bold" if nm == "X" else "normal")
        axes[nm] = (a, top, hgt)
        top += hgt + gap
    axes["X"][0].text(24, rngs["X"][1], "absent", fontsize=5.6, color=CRIMSON,
                      ha="center", va="bottom", fontweight="bold")
    cv.text(x0, top - 0.01, "\u2190 104 weeks \u2192", fontsize=5.7, color=INK3)

    # Right-hand parameter tally with subtle pill badges + exact shared bracket (2+2+2+1+2 = 9!)
    cx = 6.08

    def pchips(y_mid, names, n, col_p, note=None):
        cv.text(cx, y_mid - 0.02, names, fontsize=6.2, color=INK, va="center")
        pill = mpatches.FancyBboxPatch((6.70 / W, (cv.H - y_mid - 0.065) / cv.H),
                                       0.21 / W, 0.16 / cv.H,
                                       boxstyle="round,pad=0.002,rounding_size=0.008",
                                       facecolor=col_p, edgecolor="none", alpha=0.13,
                                       transform=cv.fig.transFigure)
        cv.fig.patches.append(pill)
        cv.text(6.805, y_mid - 0.01, str(n), fontsize=7.0, fontweight="bold",
                color=col_p, va="center", ha="center")
        if note:
            cv.text(cx, y_mid + 0.11, note, fontsize=5.55, color=INK3, va="center")

    _, tX, hX = axes["X"]
    _, tL, hL = axes["L"]
    _, txi, hxi = axes["xi"]
    _, te, he = axes["eps"]
    pchips(tX + hX / 2, r"$a_{\rm abs}\ \ b_{\rm abs}$", 2, CRIMSON, "intermittent absence")
    pchips(tL + hL / 2, r"$\sigma_L\ \ c_J$", 2, INK, "smooth drift + rare shifts")
    pchips(txi + hxi / 2 - 0.04, r"$\phi\ \ a_\xi$", 2, VIOLET, "persistence, amplitude")
    pchips(te + he / 2 - 0.04, r"$a_{\rm obs}$", 1, INK2, "1-week noise floor")
    # Shared bracket across xi & eps
    yb0, yb1 = txi + 0.03, te + he - 0.01
    bx = 6.00
    cv.fig.add_artist(plt.Line2D([bx / W] * 2, [(cv.H - yb0) / cv.H, (cv.H - yb1) / cv.H],
                                 color=INK3, lw=0.65))
    for yy in (yb0, yb1):
        cv.fig.add_artist(plt.Line2D([bx / W, (bx + 0.04) / W], [(cv.H - yy) / cv.H] * 2,
                                     color=INK3, lw=0.65))

    yrow = top + 0.21
    cv.hline(x0 - 0.94, 6.92, yrow - 0.06, color=HAIR, lw=0.6)
    cv.text(x0 - 0.94, yrow, "Shared by wave & burst (bracket):", fontsize=5.8, color=INK2)
    cv.text(x0 - 0.94, yrow + 0.14, r"$b_T$ rank slope of noise  $\cdot$  $s_{\rm vol}$ volatility trait",
            fontsize=6.1, color=INK)
    cv.text(5.78, yrow + 0.14, "2", fontsize=7.0, fontweight="bold", color=INK, ha="right")
    cv.text(cx, yrow, "estimated scalars", fontsize=5.8, color=INK2)
    cv.text(cx, yrow + 0.13, "2+2+2+1+2 =", fontsize=6.0, color=INK)
    cv.text(6.91, yrow + 0.07, "9", fontsize=12.0, fontweight="bold", color=INK, ha="right")
    cv.text(x0 - 0.94, yrow + 0.31, r"Fixed convention, not estimated: rare-shift rate $\lambda_J$ = 0.02/wk",
            fontsize=5.75, color=INK3)

    footnote(cv, cv.H - 0.34,
             "*Instagram is query-censored (negative control) and analysed only via the \u00a72z-c censoring apparatus.\n"
             "Interval grammar: capped I-beam = frequentist 90% CI; flat shaded band = Monte Carlo spread across simulation seeds.")
    save_fig(cv.fig, "fig2_scale_volatility_model")


# =============================================================================
# FIGURE 3: Stacked Dilemma, Log Cleveland Rivals, Log Ablation + Consequence & Beeswarm
# =============================================================================
P3 = ["fb", "rc", "rs"]


def _arm(k, a):
    p = PANEL[k]
    return RIVAL["panels"][p]["arms"].get(a) or COMP["panels"][p]["arms"][a]


def _cells(a, stratum="all"):
    out = []
    for k in P3:
        for h, v in _arm(k, a)["by_h"].items():
            if stratum is None:
                out += list(v["strata"].values())
            else:
                out.append(v["strata"][stratum])
    return out


def make_fig3():
    cv = Canvas(8.02)
    fig = cv.fig
    styles = {
        "R0_rw_raw": dict(color=VIOLET, lw=1.35, ls="-", marker="o", ms=3.0,
                          mfc=VIOLET, label="1-state walk, weekly \u03c3"),
        "R0_rw_lasting": dict(color=VIOLET_L, lw=1.35, ls=(0, (3, 1.5)),
                              marker="s", ms=2.8, mfc="white",
                              label=r"1-state walk, lasting $\sigma_L$"),
        "R1_gibrat_core": dict(color="#7A766F", lw=1.15, ls="-", marker="o",
                               ms=2.3, mfc="#7A766F",
                               label="same walk + our passing layer"),
    }

    # --- Panel A (Antigravity stacked X-CRPS + cov90 in Opus clean log2 ratio scale!) ---
    cv.header(0.06, 0.08, "A", "One timescale cannot keep both the week and the year",
              "Same driftless Gibrat backbone calibrated two ways vs. 9-parameter model (3-panel December benchmark).\n"
              r"Top: X-CRPS ratio ($\log_2$). Bottom: 90% interval coverage directly beneath each horizon.")
    for j, k in enumerate(P3):
        lx = 0.58 + j * 1.28
        axt = cv.ax(lx, 0.82, 1.04, 1.06)
        axb = cv.ax(lx, 1.96, 1.04, 0.62)
        clean(axt)
        clean(axb)

        axt.axhline(1.0, color=INK, lw=0.95, zorder=2)
        axb.axhspan(0.85, 0.95, color=WASH, lw=0, zorder=0)
        axb.axhline(0.90, color=INK3, lw=0.65, ls=(0, (3, 2)), zorder=1)

        A_p4 = _arm(k, "P4_m3_9sc")["by_h"]
        hs = sorted(A_p4, key=int)
        xs = [int(h) for h in hs]
        axb.plot(xs, [A_p4[h]["strata"]["all"]["cov90"] for h in hs], color=INK, lw=1.25, zorder=4)

        for a, st in styles.items():
            A = _arm(k, a)["by_h"]
            ys = [1 + A[h]["strata"]["all"]["x_crps_rel_pct"] / 100 for h in hs]
            cs = [A[h]["strata"]["all"]["cov90"] for h in hs]
            axt.plot(xs, ys, color=st["color"], lw=st["lw"], ls=st["ls"],
                     marker=st["marker"], ms=st["ms"], mfc=st["mfc"], mec=st["color"], mew=0.8, zorder=4)
            axb.plot(xs, cs, color=st["color"], lw=st["lw"] * 0.9, ls=st["ls"],
                     marker=st["marker"], ms=st["ms"] * 0.85, mfc=st["mfc"], mec=st["color"], mew=0.75, zorder=3)
            if a == "R0_rw_raw":
                axt.text(xs[-1], ys[-1] * 1.06, sgn(100 * (ys[-1] - 1), suffix="%"),
                         fontsize=5.7, color=INK, fontweight="bold", ha="center", va="bottom")

        hmax = 26 if k == "fb" else 52
        for aa in (axt, axb):
            aa.set_xscale("log")
            aa.set_xlim(0.8, hmax * 1.38)
            log_ticks(aa, "x", [1, 4, 13, hmax], ["1", "4", "13", str(hmax)])
        axt.tick_params(labelbottom=False)
        axt.set_yscale("log", base=2)
        axt.set_ylim(0.97, 3.35)
        log_ticks(axt, "y", [1, 1.25, 1.5, 2, 3], ["0%", "+25%", "+50%", "+100%", "+200%"])
        axb.set_ylim(0.25, 1.07)
        axb.yaxis.set_major_locator(mticker.FixedLocator([0.4, 0.9]))
        axb.yaxis.set_major_formatter(mticker.FixedFormatter(["0.4", "0.9"]))
        if j > 0:
            axt.tick_params(labelleft=False)
            axb.tick_params(labelleft=False)
        else:
            axt.set_ylabel("X-CRPS vs. 9-p", labelpad=2)
            axb.set_ylabel("90% cov.", labelpad=2)
        axt.set_title(NAME[k], fontsize=6.4, fontweight="bold", color=C[k], pad=4)
        if j == 1:
            axb.set_xlabel("Forecast horizon, weeks (log scale)", labelpad=2)

    ly = 2.94
    fig.add_artist(plt.Line2D([0.14 / W, 0.34 / W], [(cv.H - ly) / cv.H] * 2,
                              color=INK, lw=1.0, transform=fig.transFigure))
    cv.text(0.38, ly - 0.048, "9-param. (= 0%)", fontsize=5.9, color=INK2)
    for (a, st), lx in zip(styles.items(), [1.26, 2.40, 3.68]):
        fig.add_artist(plt.Line2D([lx / W, (lx + 0.20) / W], [(cv.H - ly) / cv.H] * 2,
                                  color=st["color"], lw=st["lw"], ls=st["ls"],
                                  marker=st["marker"], ms=st["ms"], mfc=st["mfc"],
                                  mec=st["color"], markevery=[1], transform=fig.transFigure))
        cv.text(lx + 0.24, ly - 0.048, st["label"], fontsize=5.9, color=INK2)

    # --- Panel B (Opus clean log2 Cleveland dots for Display 2 native logR CRPS!) ---
    xB = 4.46
    cv.header(xB, 0.08, "B", "Classic rivals lose on native rank forecasts",
              "Mean native log-rank CRPS vs. 9-param.\n(14 panel \u00d7 horizon cells, log scale)")
    axb2 = cv.ax(5.60, 0.84, 1.18, 1.74)
    clean(axb2, left=False)
    rivals = [("off", "I\u00f1iguez rank flux", "R6_iniguez_flux"),
              ("off", "Neutral copying", "R5_neutral_wf"),
              ("off", "Fixed-home AR(1)", "R2_ar1_fixedhome"),
              ("aug", "Firm-like, \u03b2 = 0.20", "R3_firm_gabaix"),
              ("aug", "Smooth Atlas", "R4_atlas_smooth"),
              ("aug", "Gibrat", "R1_gibrat_core"),
              ("aug", "Neutral copying (SI)", "R5_neutral_wf_plus_layer")]
    y = 0.0
    ys = []
    prev = None
    for grp, nm, a in rivals:
        if prev is not None and grp != prev:
            y -= 0.78
        ys.append(y)
        prev = grp
        v = np.mean([c["lr_crps_rel_pct"] for c in _cells(a)])
        r = 1 + v / 100
        axb2.plot([1, r], [y, y], color=HAIR, lw=0.85, zorder=1)
        if grp == "off":
            axb2.scatter([r], [y], s=20, color=INK, lw=0, zorder=4)
        else:
            axb2.scatter([r], [y], s=20, facecolor="white", edgecolor="#5E5A54", lw=0.95, zorder=4)
        lab = sgn(v, "{:.1f}", "%")
        if r > 2:
            axb2.text(r / 1.06, y + 0.39, lab, fontsize=5.8, fontweight="bold", color=INK,
                      ha="right", va="center")
        else:
            axb2.text(r * 1.04, y, lab, fontsize=5.8,
                      fontweight="bold" if grp == "off" else "normal", color=INK, va="center")
        row_label(axb2, y, nm, dx=-0.04, fontsize=6.0)
        y -= 1
    axb2.axvline(1, color=INK, lw=0.9, zorder=2)
    axb2.set_xscale("log", base=2)
    axb2.set_xlim(0.97, 2.95)
    axb2.set_ylim(ys[-1] - 0.6, 1.25)
    log_ticks(axb2, "x", [1, 1.5, 2.6], ["0%", "+50%", "+160%"])
    trb = mtrans.blended_transform_factory(axb2.transAxes, axb2.transData)
    axb2.text(-0.04, 0.88, "OFF THE SHELF", transform=trb, fontsize=5.6, color=INK3, ha="right", va="center", fontweight="bold")
    axb2.text(-0.04, ys[3] + 0.88, "WITH OUR PASSING LAYER", transform=trb, fontsize=5.6, color=INK3, ha="right", va="center", fontweight="bold")
    axb2.set_xlabel("vs. 9-parameter model (log)")

    # --- Panel C (Opus log-scale ablation cliff + Astra plain-language Consequence table!) ---
    T2 = 3.24
    cv.hline(0.06, 6.94, T2 - 0.12)
    cv.header(0.06, T2, "C", "Remove any core module and a specific stratum or structure breaks",
              "Suite A (4 panels, 119 cells): worst-stratum X-CRPS change vs. 12-parameter parent, one-sided 90% UB, and consequence")
    abl = [("P4_m3_9sc", PG2["panels"], "9-parameter core", "12\u21929", "Passes every stratum (mean \u22120.01%); IG* r1 = 0.775"),
           ("C2_9sc_pure_param", PCOMBO["g2"], "Analytical twin", "12\u21929", "Mean \u22120.19%, no lookup tables; halves Comments exits"),
           ("P5_homog_8sc", PG2["panels"], "No rank-noise slope", "9\u21928", "Reddit #1 churn 3\u20136\u00d7; Subm. exits halved (0.50%/wk)"),
           ("P6_minimal_6sc", PG2["panels"], "No absence", "8\u21926", "Instagram* returning exits collapse 26.5% \u2192 0%"),
           ("A3_s2var", PG2["panels"], "No rare shifts", "12\u219211", "52-wk Comments head cov90 falls 0.922 \u2192 0.854"),
           ("A2_svol0", PG2["panels"], "No volatility trait", "12\u219211", "1-wk quiet-stratum cov90 inflates to 0.985")]
    axc = cv.ax(1.94, T2 + 0.62, 1.88, 1.32)
    clean(axc, left=False)
    axc.axvspan(0.45, 2.0, color=WASH, lw=0, zorder=0)
    axc.axvline(2.0, color=INK2, lw=0.75, ls=(0, (3, 2)), zorder=1)
    axc.text(2.0, 0.56, "+2% rule", fontsize=5.8, color=INK2, ha="center", va="bottom", fontweight="bold")
    trc = mtrans.blended_transform_factory(axc.transAxes, axc.transData)
    axc.text(-0.08, 0.56, "Scalars", transform=trc, fontsize=5.7, color=INK3, ha="right", va="bottom", fontweight="bold")
    axc.text(-0.98, 0.56, "Model change", transform=trc, fontsize=5.7, color=INK3, ha="left", va="bottom", fontweight="bold")
    axc.text(1.06, 0.56, "Pt / UB", transform=trc, fontsize=5.7, color=INK3, ha="left", va="bottom", fontweight="bold")
    axc.text(1.43, 0.56, "Consequence", transform=trc, fontsize=5.7, color=INK3, ha="left", va="bottom", fontweight="bold")

    for i, (a, src, nm, sc, note) in enumerate(abl):
        cells = []
        for _, v in src.items():
            for h, cv_ in v["arms"][a]["by_h"].items():
                for _, sv in cv_["strata"].items():
                    cells.append((sv["x_crps_rel_pct"], sv["x_crps_rel_ub90"]))
        pt, ub = max(cells, key=lambda c: c[0])
        y = -i
        ok = pt <= 2.0
        ub_run(axc, pt, ub, y, INK, cap=0.38)
        axc.scatter([pt], [y], s=22, color=INK if ok else "white", edgecolor=INK, lw=0.95, zorder=5)
        axc.text(-0.98, y, nm, transform=trc, fontsize=6.0,
                 fontweight="bold" if a == "P4_m3_9sc" else "normal", color=INK, ha="left", va="center")
        axc.text(-0.08, y, sc, transform=trc, fontsize=5.9, color=INK2, ha="right", va="center")
        axc.text(1.06, y, f"{pt:.2f} / {ub:.2f}", transform=trc, fontsize=5.8,
                 fontweight="bold" if not ok else "normal", color=INK, ha="left", va="center")
        axc.text(1.43, y, note, transform=trc, fontsize=5.75, color=INK2, ha="left", va="center")
    axc.set_xscale("log")
    axc.set_xlim(0.45, 34)
    axc.set_ylim(-5.55, 0.55)
    log_ticks(axc, "x", [1, 2, 5, 10, 20], ["+1%", "+2%", "+5%", "+10%", "+20%"])
    axc.set_xlabel("Worst-stratum X-CRPS change (log scale)", labelpad=2)
    kyc = T2 + 2.26
    mk(cv, 2.08, kyc + 0.048, mfc=INK)
    cv.text(2.16, kyc, "passes \u2264+2%", fontsize=5.8, color=INK2)
    mk(cv, 2.86, kyc + 0.048, mfc="white", mec=INK)
    cv.text(2.94, kyc, "fails >+2%", fontsize=5.8, color=INK2)
    key_ub(cv, 3.56, kyc + 0.048)
    cv.text(3.76, kyc, "one-sided 90% UB", fontsize=5.8, color=INK2)

    # --- Panel D (UNANIMOUS 3/3 WINNER: Deterministic Platform-Colored Beeswarm + Named Failing Cells!) ---
    T3 = 5.72
    cv.hline(0.06, 6.94, T3 - 0.12)
    cv.header(0.06, T3, "D", "The 9-parameter model holds tightest calibration across 98 cells",
              "Observed coverage of nominal 90% forecast intervals across all 98 stratum \u00d7 horizon cells (3 panels, linear scale)")
    axd = cv.ax(0.56, T3 + 0.50, 6.32, 1.12)
    clean(axd)
    axd.axhspan(0.85, 0.95, color=WASH, lw=0, zorder=0)
    axd.axhline(0.90, color=INK, lw=0.75, ls=(0, (2.5, 2)), zorder=1)
    axd.text(6.48, 0.935, "nominal 0.90", ha="right", va="bottom", fontsize=5.8, fontweight="bold", color=INK)

    cal_arms = [
        ("P4_m3_9sc", "9-param.\nmodel"),
        ("R1_gibrat_core", "Gibrat\n(+ layer)"),
        ("R3_firm_gabaix", "Firm \u03b2=0.20\n(+ layer)"),
        ("R2_ar1_fixedhome", "Fixed-home\nAR(1) (nat.)"),
        ("R0_rw_raw", "1-state\n(weekly \u03c3)"),
        ("R0_rw_lasting", "1-state\n(lasting $\\sigma_L$)"),
        ("R5_neutral_wf", "Neutral\ncopy. (nat.)"),
    ]
    for ai, (arm, _) in enumerate(cal_arms):
        ys_v, cs_v = [], []
        for k in P3:
            for _, hd in _arm(k, arm)["by_h"].items():
                for _, sd in hd["strata"].items():
                    ys_v.append(sd["cov90"])
                    cs_v.append(C[k])
        ys_arr = np.array(ys_v, float)
        xs_arr = deterministic_beeswarm(ys_arr, float(ai), radius_x=0.044, radius_y=0.028, max_dx=0.35)
        axd.scatter(xs_arr, ys_arr, c=cs_v, s=11.0, alpha=0.84, edgecolors="white", linewidths=0.32, zorder=3)
        med = float(np.median(ys_arr))
        q10, q90 = float(np.percentile(ys_arr, 10)), float(np.percentile(ys_arr, 90))
        lo, hi = float(np.min(ys_arr)), float(np.max(ys_arr))
        axd.vlines(ai, q10, q90, color=INK, lw=1.25, zorder=4)
        axd.hlines(med, ai - 0.24, ai + 0.24, color=INK, lw=1.9, zorder=5)
        axd.text(ai, 1.065, f"[{lo:.2f}, {hi:.2f}]", ha="center", va="bottom",
                 fontsize=5.65, fontweight="bold" if ai == 0 else "normal",
                 color=INK if ai == 0 else INK2)

    # Named failure callouts pointing directly to actual worst stratum cells (uniform neutral INK2 — zero color clash!)
    axd.annotate("52w high-vol (0.71)", xy=(3.0, 0.710), xytext=(2.58, 0.44),
                 fontsize=5.5, color=INK2, ha="center", va="top",
                 arrowprops=dict(arrowstyle="->", color=INK2, lw=0.65, connectionstyle="arc3,rad=0.14"))
    axd.annotate("1w high-vol (0.19)", xy=(5.0, 0.193), xytext=(4.32, 0.20),
                 fontsize=5.5, color=INK2, ha="right", va="center",
                 arrowprops=dict(arrowstyle="->", color=INK2, lw=0.65, connectionstyle="arc3,rad=-0.08"))
    axd.annotate("1w head (0.05)", xy=(6.0, 0.045), xytext=(5.34, 0.05),
                 fontsize=5.5, color=INK2, ha="right", va="center",
                 arrowprops=dict(arrowstyle="->", color=INK2, lw=0.65, connectionstyle="arc3,rad=-0.06"))

    # Platform key + bar key in bottom-left open space
    for j, (k, dx) in enumerate([("fb", 0.0), ("rc", 0.85), ("rs", 1.85)]):
        axd.scatter([-0.42 + dx], [0.08], s=14, color=C[k], edgecolors="white", lw=0.35, zorder=5)
        axd.text(-0.32 + dx, 0.08, SHORT[k], fontsize=5.8, color=INK2, va="center", ha="left")
    axd.text(-0.44, 0.24, "bar = median \u00b7 spine = 10\u201390th pct. \u00b7 brackets = [min, max]",
             fontsize=5.6, color=INK3, va="center", ha="left")

    axd.set_xticks(range(len(cal_arms)))
    axd.set_xticklabels([a[1] for a in cal_arms], fontsize=5.9, color=INK)
    axd.set_xlim(-0.56, 6.56)
    axd.set_ylim(-0.04, 1.18)
    axd.set_yticks([0.0, 0.25, 0.5, 0.75, 1.0])
    axd.set_yticklabels(["0", "0.25", "0.5", "0.75", "1"])
    axd.set_ylabel("Observed 90% cov.", labelpad=2)
    axd.grid(axis="y", color=HAIR, lw=0.45)

    footnote(cv, cv.H - 0.34,
             "Panels A, B, D: 3-panel December benchmark (Facebook, Comments, Submissions; IG* excluded due to query censoring; 5 origins \u00d7 39 draws, 98 stratum cells).\n"
             "Panel C: 4-panel November ablation suite (119 cells vs. 12-param parent). Suites use distinct estimator conventions and are never placed on one axis.")
    save_fig(cv.fig, "fig3_twotimescale_rivals_ablation")


# =============================================================================
# FIGURE 4: 4-Across % Hook, Signed Channels, #1 Barcode & Separated 20-Seed HOPs
# =============================================================================
def make_fig4():
    cv = Canvas(7.78)
    fig = cv.fig
    rows = ["fb", "ig", "rc", "rs"]

    # --- Panel A (Opus 4-across % change hook + Astra bold D readouts underneath!) ---
    cv.header(0.06, 0.08, "A", "On Reddit, declines persist while big gains fade",
              "Next-window % change by prior-window change decile (permanent-rank strata) vs. each panel's 20-seed homogeneous null")
    pct = [-0.2, -0.1, 0.0, 0.1, 0.2]
    for j, k in enumerate(rows):
        ax = cv.ax(0.58 + j * 1.62, 0.78, 1.30, 1.08)
        clean(ax)
        G = GOLD["panels"][PANEL[k]]
        dec = np.arange(1, 11)
        oy = np.asarray(G["emp"]["dec_y"])
        lo = np.array([d["q05"] for d in G["g1_s2"]["dec_y"]])
        hi = np.array([d["q95"] for d in G["g1_s2"]["dec_y"]])
        ax.fill_between(dec, lo, hi, color=GRAY_MC, lw=0, zorder=1)
        ax.axhline(0, color=RULE, lw=0.55, zorder=0)
        if k in ("rc", "rs"):
            s3 = np.array([d["mean"] for d in G["g1_s3"]["dec_y"]])
            ax.plot(dec, s3, color=INK, lw=0.85, ls=(0, (2.5, 1.5)), zorder=3)
            below = oy < lo
            ax.fill_between(dec, oy, lo, where=below, interpolate=True,
                            color=tint(C[k], 0.70), lw=0, zorder=2)
        ax.plot(dec, oy, color=C[k], lw=1.4, zorder=4)
        ax.scatter(dec, oy, s=11, color=C[k], lw=0, zorder=5)
        ax.set_xlim(0.5, 10.5)
        ax.set_ylim(-0.31, 0.24)
        log_ticks(ax, "y", [np.log1p(p) for p in pct],
                  ["\u221220%", "\u221210%", "0", "+10%", "+20%"])
        log_ticks(ax, "x", [1, 10], ["biggest\nfallers", "biggest\nrisers"])
        ax.xaxis.set_minor_locator(mticker.FixedLocator(range(2, 10)))
        if j > 0:
            ax.tick_params(labelleft=False)
        else:
            ax.set_ylabel("Next-window change")
        ax.set_title(NAME[k], fontsize=6.4, fontweight="bold", color=INK, pad=11)
        ax.text(0.5, 1.035, f"{WINDOW_A[k]}-week windows", transform=ax.transAxes,
                fontsize=5.7, color=INK3, ha="center", va="bottom")
        # Crisp Astra-inspired bold D readout directly beneath each facet!
        D = G["emp"]["D"]
        lo_, hi_ = D_CI_RECORDED[k]
        cx_f = 0.58 + j * 1.62 + 0.65
        cv.text(cx_f, 2.16, f"D = {sgn(D, '{:.2f}')}", fontsize=6.6,
                fontweight="bold" if lo_ > 0 else "normal",
                color=C[k] if lo_ > 0 else INK, ha="center")
        cv.text(cx_f, 2.29, f"[{sgn(lo_, '{:.2f}')}, {sgn(hi_, '{:.2f}')}]",
                fontsize=5.7, color=INK2, ha="center")

    ly = 2.50
    chip(cv, 0.58, ly - 0.035, 0.22, 0.07, GRAY_MC)
    cv.text(0.86, ly - 0.052, "homogeneous null (S2), 90% of 20 seeds", fontsize=5.8, color=INK2)
    fig.add_artist(plt.Line2D([3.02 / W, 3.24 / W], [(cv.H - ly) / cv.H] * 2,
                              color=INK, lw=0.85, ls=(0, (2.5, 1.5)), transform=fig.transFigure))
    cv.text(3.30, ly - 0.052, "drift + surges (S3), out-of-moment", fontsize=5.8, color=INK2)
    chip(cv, 5.26, ly - 0.035, 0.09, 0.07, tint(C["rc"], 0.70))
    chip(cv, 5.35, ly - 0.035, 0.09, 0.07, tint(C["rs"], 0.70))
    cv.text(5.50, ly - 0.052, "decline beyond null", fontsize=5.8, color=INK2)

    # --- Panel B (Opus signed hatched covariance + nested 71%/64% D bars + retention partial r!) ---
    T2 = 2.82
    cv.hline(0.06, 6.94, T2 - 0.12)
    cv.header(0.06, T2, "B", "Production structure aligns with where lasting change lives",
              "Log activity splits identically into posting volume N and engagement per item E:  log activity = log N + log E")
    top = T2 + 0.68
    hB = 1.06
    sub_t = top - 0.19
    producer = {"fb": "one producer", "ig": "one producer",
                "rc": "many members", "rs": "many members"}

    ax1 = cv.ax(1.12, top, 1.62, hB)
    clean(ax1, left=False)
    cv.text(1.12, sub_t, "Share of lasting variance", fontsize=6.1, color=INK, fontweight="bold")
    hh = 0.56
    for i, k in enumerate(rows):
        y = -i
        n, e = VARSHARE[k]
        cov = 100 - n - e
        ax1.add_patch(mpatches.Rectangle((0, y - hh / 2), n, hh, lw=0, facecolor=CH_N))
        ax1.add_patch(mpatches.Rectangle((n + 0.8, y - hh / 2), e - 0.8, hh, lw=0, facecolor=CH_E))
        if cov >= 0:
            ax1.add_patch(mpatches.Rectangle((n + e + 0.8, y - hh / 2), cov - 0.8, hh,
                                             facecolor="white", edgecolor="#7E7A71", hatch="//////", lw=0.45))
        else:
            ax1.add_patch(mpatches.Rectangle((cov, y - hh / 2), -cov, hh,
                                             facecolor="white", edgecolor="#7E7A71", hatch="//////", lw=0.45))
        if n > 14:
            ax1.text(2.2, y, f"{n:.0f}%", color="white", fontsize=5.9, va="center", fontweight="bold")
        if e > 14:
            ax1.text(n + 2.8, y, f"{e:.0f}%", color=INK, fontsize=5.9, va="center", fontweight="bold")
        else:
            ax1.text(n + e + 1.5, y + 0.44, f"E {e:.0f}%", color=INK2, fontsize=5.6, va="center")
        if k == "fb":
            ax1.text(-1.5, y + 0.44, f"2Cov {sgn(cov, '{:.0f}', '%')} (left of 0)",
                     color=INK2, fontsize=5.6, va="center", ha="left")
        row_label(ax1, y + 0.15, NAME[k], dx=-0.05, fontsize=6.1)
        row_label(ax1, y - 0.20, producer[k], dx=-0.05, fontsize=5.6, color=INK3)
    ax1.axvline(0, color=INK2, lw=0.55)
    ax1.set_xlim(-4, 102)
    ax1.set_ylim(-3.5, 0.56)
    ax1.xaxis.set_major_locator(mticker.FixedLocator([0, 50, 100]))
    ax1.xaxis.set_major_formatter(mticker.FixedFormatter(["0", "50", "100%"]))

    ax2 = cv.ax(3.18, top, 1.45, hB)
    clean(ax2, left=False)
    cv.text(3.18, sub_t, r"Asymmetry split, $D = D_N + D_E$", fontsize=6.1, color=INK, fontweight="bold")
    att = SCREEN3["attribution"]
    for i, k in enumerate(rows):
        y = -i
        dn, de = att[PANEL[k]]["point"]["D_N"], att[PANEL[k]]["point"]["D_E"]
        g = 0.003
        ax2.add_patch(mpatches.Rectangle((0, y - hh / 2), dn, hh, lw=0, facecolor=CH_N))
        start = dn + (g if dn * de > 0 and de > 0 else (-g if dn * de > 0 else 0))
        ax2.add_patch(mpatches.Rectangle((start, y - hh / 2), de, hh, lw=0, facecolor=CH_E))
        D = dn + de
        ax2.plot([D, D], [y - 0.42, y + 0.42], color=INK, lw=1.05, zorder=5)
        ax2.text(D + (0.008 if D > 0 else -0.008), y + 0.02, sgn(D, "{:.2f}"),
                 fontsize=5.8, color=INK, va="center", ha="left" if D > 0 else "right")
        if k in ("rc", "rs"):
            ax2.text(dn / 2, y, f"{100 * dn / D:.0f}%", color="white",
                     fontsize=5.7, va="center", ha="center", fontweight="bold")
    ax2.axvline(0, color=INK2, lw=0.55)
    ax2.set_xlim(-0.12, 0.27)
    ax2.set_ylim(-3.5, 0.56)
    ax2.xaxis.set_major_locator(mticker.FixedLocator([-0.1, 0, 0.1, 0.2]))
    ax2.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: "0" if abs(v) < 1e-9 else sgn(v, "{:.1f}")))

    ax3 = cv.ax(5.30, top, 1.32, hB)
    clean(ax3, left=False)
    cv.text(5.30, sub_t, "Volume-driven gains retained?", fontsize=6.1, color=INK, fontweight="bold")
    vf = SCREEN3["volume_forecast_screen"]
    for i, k in enumerate(rows):
        y = -i
        r = vf[PANEL[k]]["check_partial_corr"]
        q = vf[PANEL[k]]["shuffle_q95_corr"]
        mc_band(ax3, 0, q, y, 0.46, WASH)
        ax3.plot([q, q], [y - 0.23, y + 0.23], color=INK3, lw=0.75)
        ax3.scatter([r], [y], s=22, color=C[k], lw=0, zorder=5)
        x_lbl = q + 0.004 if (r < q and (q - r) < 0.015) else r + 0.0055
        ax3.text(x_lbl, y, f"{r:.3f}", fontsize=5.8, color=INK, va="center",
                 fontweight="bold" if r > q else "normal")
    ax3.set_xlim(0, 0.098)
    ax3.set_ylim(-3.5, 0.56)
    ax3.xaxis.set_major_locator(mticker.FixedLocator([0, 0.04, 0.08]))
    ax3.xaxis.set_major_formatter(mticker.FixedFormatter(["0", "0.04", "0.08"]))
    ax3.set_xlabel("4-week partial r", labelpad=2)

    kyB = top + hB + 0.34
    chip(cv, 1.12, kyB - 0.035, 0.14, 0.075, CH_N)
    cv.text(1.30, kyB - 0.055, "volume N (items posted)", fontsize=5.85, color=INK2)
    chip(cv, 2.52, kyB - 0.035, 0.14, 0.075, CH_E)
    cv.text(2.70, kyB - 0.055, "engagement / item E", fontsize=5.85, color=INK2)
    chip(cv, 3.84, kyB - 0.035, 0.14, 0.075, "white", ec="#7E7A71", hatch="//////", lw=0.45)
    cv.text(4.02, kyB - 0.055, "2Cov(N, E), signed", fontsize=5.85, color=INK2)
    chip(cv, 5.10, kyB - 0.035, 0.14, 0.075, WASH)
    cv.text(5.28, kyB - 0.055, "below shuffle 95th pct.", fontsize=5.85, color=INK2)

    # --- Panel C (Opus + Astra: 4-yr #1 share + razor-thin weekly #1 barcodes + FB contrast) ---
    T3 = 5.16
    cv.hline(0.06, 6.94, T3 - 0.12)
    cv.header(0.06, T3, "C", "Holding #1 is not holding your share",
              "Same #1 for four years while its top-K share\nshrinks (annual share + weekly #1 barcode)")
    bc = CACHE["rank1_barcode"]
    axs = cv.ax(0.42, T3 + 0.70, 1.94, 0.78)
    clean(axs)
    for kk, panel in (("rc", "reddit_comments_ext"), ("rs", "reddit_submissions_long")):
        d = bc[panel]
        xs = [26 + 52 * i for i in range(len(d["years"]))]
        axs.plot(xs, d["ann_share_pct"], color=C[kk], lw=1.4, zorder=4)
        axs.scatter(xs, d["ann_share_pct"], s=12, color=C[kk], lw=0, zorder=5)
        v0, v1 = d["ann_share_pct"][0], d["ann_share_pct"][-1]
        nm_ = "r/AskReddit" if kk == "rc" else "r/memes"
        axs.text(xs[-1] + 7, v1, f"{v1:.1f}%", fontsize=5.8, color=INK, va="center", fontweight="bold")
        axs.text(xs[-1] + 48, v1, nm_, fontsize=5.9, color=INK, va="center", fontweight="bold")
        axs.text(xs[0] - 7, v0, f"{v0:.1f}%", fontsize=5.8, color=INK, va="center", ha="right")
    axs.set_xlim(-42, 294)
    axs.spines["bottom"].set_bounds(0, 213)
    axs.set_ylim(0, 13.6)
    axs.yaxis.set_major_locator(mticker.FixedLocator([0, 5, 10]))
    axs.yaxis.set_major_formatter(mticker.FixedFormatter(["0", "5%", "10%"]))
    axs.xaxis.set_major_locator(mticker.FixedLocator([0, 52, 104, 156, 208]))
    axs.xaxis.set_major_formatter(mticker.NullFormatter())
    axs.tick_params(axis="x", length=1.6)
    axs.set_ylabel("Annual share", labelpad=2)

    for jj, (kk, panel, who) in enumerate((("rc", "reddit_comments_ext", "r/AskReddit"),
                                           ("rs", "reddit_submissions_long", "r/memes"))):
        d = bc[panel]
        r1 = np.asarray(d["r1_weekly"])
        tb = T3 + 1.72 + jj * 0.31
        axb = cv.ax(0.42, tb, 1.94, 0.11)
        clean(axb, left=False, bottom=False)
        axb.add_patch(mpatches.Rectangle((0, 0), len(r1), 1, facecolor="#EEEBE5", lw=0))
        wks = np.where(r1 == 1)[0]
        axb.vlines(wks + 0.5, 0, 1, color=C[kk], lw=0.58)
        axb.set_xlim(-42, 294)
        axb.set_ylim(0, 1)
        extra = " (196 full univ.)" if kk == "rs" else ""
        cv.text(0.42, tb - 0.135, f"{who} at #1 in {d['n_r1']} of {d['T']} weeks{extra}",
                fontsize=5.75, color=INK2)
    cv.text(0.42 + 1.94 * 42 / 336, T3 + 2.18, "2019", fontsize=5.7, color=INK3)
    cv.text(0.42 + 1.94 * (213 + 42) / 336, T3 + 2.18, "2022", fontsize=5.7, color=INK3, ha="right")

    # Facebook mirror (own axis: top-54 share)
    axf = cv.ax(2.78, T3 + 0.70, 0.62, 0.78)
    clean(axf)
    hsb = [100 * v for v in PG1["panels"]["facebook_a"]["emp"]["head_share_blocks"]]
    axf.plot([1, 2, 3], hsb, color=C["fb"], lw=1.4)
    axf.scatter([1, 2, 3], hsb, s=12, color=C["fb"], lw=0, zorder=5)
    for xx, v in zip([1, 2, 3], hsb):
        axf.text(xx, v + 2.3, f"{v:.1f}", fontsize=5.7, color=INK, ha="center", va="bottom")
    axf.set_ylim(0, 32)
    axf.set_xlim(0.6, 3.4)
    axf.yaxis.set_major_locator(mticker.FixedLocator([0, 10, 20, 30]))
    axf.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: "0" if v == 0 else f"{v:.0f}%"))
    log_ticks(axf, "x", [1, 2, 3], ["H1", "H2", "H3"])
    axf.set_title("Facebook top-54\nshare, 26-wk halves", fontsize=5.9, color=INK, pad=3, fontweight="bold")
    fb_churn = 100 * PG1["panels"]["facebook_a"]["emp"]["turnover"][_quarter_keys("facebook_a")[0]]
    cv.text(2.62, T3 + 1.68, f"\u2026while {fb_churn:.1f}% of\nthose 54 pages turn\nover each half-year",
            fontsize=5.75, color=INK2, linespacing=1.18)

    # --- Panel D (Separated Side-by-Side 20-Seed Stationary HOPs + Log2 Waterfall Identity!) ---
    xD = 3.62
    cv.header(xD, T3, "D", "Reddit's head thinned out via volume, not karma/post",
              "Left: matched blockwise K/64 share vs. 20 stationary simulations.\n"
              "Right: exact 2019\u21922022 annual Submissions top-78 identity.")
    hops = CACHE["head_share_hops"]
    for jj, kk in enumerate(["rc", "rs"]):
        ax = cv.ax(4.00 + jj * 0.74, T3 + 0.78, 0.60, 1.12)
        clean(ax)
        for tr_ in hops[PANEL[kk]]:
            ax.plot([1, 2, 3, 4], [100 * v for v in tr_], color="#BFB9AF", lw=0.55, zorder=2)
        obs = [100 * v for v in PG1["panels"][PANEL[kk]]["emp"]["head_share_blocks"]]
        ax.plot([1, 2, 3, 4], obs, color=C[kk], lw=1.6, zorder=4)
        ax.scatter([1, 2, 3, 4], obs, s=12, color=C[kk], lw=0, zorder=5)
        ax.text(0.92, obs[0] + 3.0, f"{obs[0]:.1f}", fontsize=5.7, ha="left", va="bottom", color=INK)
        ax.text(4, obs[-1] - 3.0, f"{obs[-1]:.1f}", fontsize=5.8, ha="center", va="top",
                color=C[kk], fontweight="bold")
        ax.set_ylim(25, 80)
        ax.set_xlim(0.6, 4.4)
        ax.yaxis.set_major_locator(mticker.FixedLocator([30, 45, 60, 75]))
        ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:.0f}%"))
        log_ticks(ax, "x", [1, 4], ["2019", "2022"])
        if jj:
            ax.tick_params(labelleft=False)
        Kh = {"rc": "top 195", "rs": "top 78"}[kk]
        ax.set_title(f"{SHORT[kk]}\n{Kh}", fontsize=5.9, color=INK, pad=3, fontweight="bold")
    cv.text(4.00, T3 + 2.16, "grey: 20 matched stationary trajectories", fontsize=5.75, color=INK2)

    # Multiplicative log2 waterfall of annual top-78 accounting
    axw = cv.ax(5.60, T3 + 0.84, 1.30, 1.06)
    clean(axw, left=False)
    ps0, ps1 = 22.4, 8.7
    rk0, rk1 = 2.25, 3.92
    hs0, hs1 = 50.2, 34.0
    f_ps, f_rk, f_hs = ps1 / ps0, rk1 / rk0, hs1 / hs0
    items = [(f"{ps0:.1f}% \u2192 {ps1:.1f}%", 1.0, f_ps, CH_N, "Share of all posts"),
             (f"{rk0:.2f}\u00d7 \u2192 {rk1:.2f}\u00d7", f_ps, f_ps * f_rk, "#8E8779", "\u00d7 relative karma/post"),
             (f"{hs0:.1f}% \u2192 {hs1:.1f}%", 1.0, f_hs, INK, "= share of karma")]
    for i, (val, a0, a1, col, nm) in enumerate(items):
        y = -i
        axw.annotate("", xy=(a1, y), xytext=(a0, y),
                     arrowprops=dict(arrowstyle="-|>,head_length=0.35,head_width=0.18",
                                     color=col, lw=2.6 if i < 2 else 1.7, shrinkA=0, shrinkB=0))
        mult = a1 / a0
        axw.text(0.27, y + 0.41, nm, fontsize=5.8, color=INK, va="center",
                 fontweight="bold" if i == 2 else "normal")
        axw.text(0.27, y - 0.33, val, fontsize=5.65, color=INK2, va="center")
        axw.text(0.67, y - 0.33, f"\u00d7{mult:.2f}", fontsize=5.7, color=INK,
                 va="center", ha="left", fontweight="bold")
    axw.axvline(1, color=INK3, lw=0.65)
    axw.set_xscale("log", base=2)
    axw.set_xlim(0.26, 1.25)
    axw.set_ylim(-2.65, 0.70)
    log_ticks(axw, "x", [0.25, 0.5, 1], ["\u00d7\u00bc", "\u00d7\u00bd", "\u00d71"])
    axw.set_xlabel("2022 \u00f7 2019 (log scale)", labelpad=2)

    footnote(cv, cv.H - 0.32,
             "*Instagram is query-censored (negative control) and analysed only via the \u00a72z-c censoring apparatus (16-week windows in A).  "
             "Grey bands/lines are 20-seed\nMonte Carlo spreads; bracketed D intervals are 90% cluster CIs.  "
             "C and D use distinct estimators (#1 share, top-54, blockwise K/64, annual top-78) on separate axes.")
    save_fig(cv.fig, "fig4_departures_and_concentration")


def main():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        make_fig1()
        make_fig2()
        make_fig3()
        make_fig4()
    glyph_w = [str(w.message) for w in caught if "glyph" in str(w.message).lower()]
    probs = GLYPH_PROBLEMS + glyph_w
    print("Glyph problems:", len(probs))
    for p in sorted(set(probs)):
        print("  ", p)


if __name__ == "__main__":
    main()
