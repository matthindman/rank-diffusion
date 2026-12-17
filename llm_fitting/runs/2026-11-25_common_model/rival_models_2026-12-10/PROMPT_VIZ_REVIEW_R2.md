# Round 2 Visual & Rigor Critique: Redesigned 4-Figure PNAS Proof-of-Concept Suite

**Task:** Visually inspect all **four redesigned 17.8 cm PNAS proof-of-concept figures** (and `llm_fitting/runs/2026-11-25_common_model/make_substantive_figures.py` if you want to verify any data provenance) and give a concise, ruthless, high-signal **Round 2 critique**. Strictly read-only: no file edits, no simulations, no sealed data.

**Rendered PNGs to visually inspect:**
1. `llm_fitting/figures_substantive_2026-11-27/fig1_paradox_overtaking_tails.png`
2. `llm_fitting/figures_substantive_2026-11-27/fig2_scale_volatility_model.png`
3. `llm_fitting/figures_substantive_2026-11-27/fig3_twotimescale_rivals_ablation.png`
4. `llm_fitting/figures_substantive_2026-11-27/fig4_departures_and_concentration.png`

## Concise Review Questions (Max ~400 Words Total — Diminishing-Returns Discipline)
For each figure (`Fig 1`, `Fig 2`, `Fig 3`, `Fig 4`), check:
1. **Any remaining statistical/provenance mismatch or misleading encoding?** (e.g., mismatched estimators, unlabeled interval types, clipped bars, misleading axes, missing caveats)
2. **Any remaining visual/typographic blemish at print size (17.8 cm)?** (e.g., label collisions, cramped ticks, illegible sub-6pt text, awkward alignment, wasted whitespace, color/marker inconsistency)
3. **Verdict per figure:** Classify strictly as:
   - **[MUST FIX]** (concrete data, honesty, or legibility flaw that clearly improves the figure)
   - **[POLISH]** (small, quick visual upgrade worth doing if cheap)
   - **[DONE / PNAS-READY]** (reached diminishing returns — stop iterating!)
