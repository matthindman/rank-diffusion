# Round 1 Visual & Strategic Critique: Substantive Insights & PNAS Proof-of-Concept Figures

**Task:** Conduct BOTH a **big-picture architectural assessment** AND a **detailed visual & quantitative critique** of our current data visualizations for `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`, explicitly aligned with the **4 double-column main figures called for in `paper/pnas_template_9sc.tex`** AND our newly completed **3-panel rival-model + two-timescale dilemma benchmark** (`llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md`).

**Rules:** Strictly read-only (no file edits, no simulations, no sealed data). Inspect the actual rendered PNG images AND the code/docs!

**Files to inspect:**
1. **Rendered PNG figures (LOOK AT ALL 4 IMAGES):**
   - `llm_fitting/figures_substantive_2026-11-27/fig1_universal_backbone_jumps.png`
   - `llm_fitting/figures_substantive_2026-11-27/fig2_feeds_vs_communities.png`
   - `llm_fitting/figures_substantive_2026-11-27/fig3_multiscale_and_pareto.png`
   - `llm_fitting/figures_substantive_2026-11-27/fig4_scale_and_concentration.png`
2. **Plotting script:** `llm_fitting/runs/2026-11-25_common_model/make_substantive_figures.py`
3. **Substantive insights memo:** `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`
4. **PNAS article template (figure placeholders & captions):** `paper/pnas_template_9sc.tex` (lines 249–475)
5. **New 3-panel rival & two-timescale benchmark:** `llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md`

## Please Provide Two Clear Parts (High-Signal, Specific, Zero Fluff)

### Part 1 — Big-Picture Assessment (What Should We Visualize?)
1. **Are we visualizing the right things?** Compare our existing 4 figures against both the 5 substantive findings in `SUBSTANTIVE_INSIGHTS` and the 4 main figures planned in `paper/pnas_template_9sc.tex` (plus our new 3-panel rival/two-timescale benchmark). What major discoveries currently have **no real visualization** (or are buried in text boxes / replaced by internal development plumbing)?
2. **Proposed Blueprint (4–5 Publication-Grade Proof-of-Concept Figures):** Recommend the exact set of **4 (or 5) multi-panel figures** that should anchor `SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` AND serve directly as high-craft PNAS proofs of concept (designed at PNAS double-column **17.8 cm** width, 6–10 pt typography, bold uppercase **A, B, C, D** panel tags, colorblind-safe Okabe–Ito palette, direct labeling where cleaner than legends, zero internal arm codes or audit jargon). For each figure, name the exact panels (A, B, C, D) and the exact story each panel tells in one line.

### Part 2 — Detailed Visual & Quantitative Critique of the Existing 4 Figures
Go figure-by-figure (`fig1`, `fig2`, `fig3`, `fig4`) and call out **every concrete flaw** in visual craft, statistical honesty, or clarity—e.g.:
- Missing uncertainty/seed bands or null baselines (`S2` null, stationary head-share band, 90% CIs)
- "Text-box-as-chart" anti-patterns (stuffing key quantitative data into callout boxes instead of plotting them)
- Misleading scales, incompatible block periods on shared axes, >100% stacked-bar artifacts, or misleading 2-point dashed lines
- Typography, legend placement, direct labeling, visual hierarchy, arrow collisions, wasted whitespace, or internal jargon (`Track A`, `R9-B`, `§2z-c` where plain English works better)
- Specific, concrete upgrades (chart types, layout geometry, encodings, color hierarchy) that would make each figure genuinely **PNAS/Nature-grade: rigorous, rich, clear, and a pleasure to look at**.
