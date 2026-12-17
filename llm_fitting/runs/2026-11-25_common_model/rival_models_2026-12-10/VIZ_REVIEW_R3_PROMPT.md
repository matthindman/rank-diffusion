You are doing a fast **Round 3 final visual & scientific sign-off** on our 4 redesigned PNAS proof-of-concept figures (`17.8 cm` double-column width, 300 dpi PNG + vector PDF) for `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md`.

### Changes implemented since Round 2 (in `llm_fitting/runs/2026-11-25_common_model/make_substantive_figures.py`):
- **Fig 1 (`fig1_paradox_overtaking_tails.png`)**:
  - 1A now uses each panel's exact benchmark presence rule (`gold.PANELS[pn]["pres"]`: 0.90 FB/Reddit, 0.75 IG) and labels y-axis `"Log activity relative to rank K"`.
  - 1B title tightened (`"Most exits are overtakes"`), IG returning bar formatted to `"21.8%"`.
  - 1C smooth-diffusion label moved cleanly below dashed lines; tighter x-axis.
  - 1D Typical-movement fit changed to distinct gray `x` marker (`"6-seed 5–95% range"`); IG `0.74×` moved cleanly above diamond so it never crosses the `1.0×` line.
- **Fig 2 (`fig2_scale_volatility_model.png`)**:
  - 2A title tightened (`"Large communities diversify weakly"`); `Facebook†` replaces `Facebook*` (reserving `*` strictly for query-censored Instagram using the §2z-c censoring apparatus) with muted filled square.
  - 2B legend moved above panel (zero overlap with `+2.7 pp`); bottom sub-panel drops the mismatched `Size-dep. vol.` row and shows ONLY the exact Submissions paired spacing counterfactual (`+6.1 pp [3.1, 9.1] (90% CI)`, 20 paired seeds).
- **Fig 3 (`fig3_twotimescale_rivals_ablation.png`)**:
  - 3A & 3B explicitly label `symlog` on transformed axes.
  - 3C plots `Analytical twin (no polish)` (`C2_9sc_pure_param`) at its actual worst stratum (`+1.54%`, 90% UB `+2.11%` at `reddit_submissions_long h1 head_K16`, directly from `parsimony_combo_results.json`), labels `+2% point rule`, and clears all text past both UB ticks and the `+2%` line.
  - 3D adds `1-state (weekly σ)`, labels `(nat.)` vs `(+ layer)`, uses evenly spaced linear y-ticks `[0.0..1.0]`, and prints the summary key (`bar = median, whisker = 10th–90th pct., brackets = [min, max]`).
- **Fig 4 (`fig4_departures_and_concentration.png`)**:
  - 4A adds shared x-axis label `"Prior-window change decile (90% cluster CIs on D)"` and proper Unicode minus signs.
  - 4B labels Facebook's `−1%` covariance explicitly and replaces `"| 95%"` with `"4w vol. retention r (tick = 95% null)"`.
  - 4C splits into two stacked sub-axes: top = single `#1` community share (`r/AskReddit`, `r/memes`), bottom = connected 3-point Facebook top-54 mirror (`23.9% → 22.2% → 22.9%` from `g6`).
  - 4D completely resolves the estimator mismatch: left = 100% pure `g6` matched estimator against exact matched `g1_s2` 20-seed 90% bands; right = 100% pure annual Submissions accounting (`Post share 22.4→8.7%`, `Karma/post 2.25→3.92×`, `Top-78 share 50.2→34.0%`).

### Your task (strictly concise — max 200 words):
Inspect the 4 updated PNGs directly:
1. `llm_fitting/figures_substantive_2026-11-27/fig1_paradox_overtaking_tails.png`
2. `llm_fitting/figures_substantive_2026-11-27/fig2_scale_volatility_model.png`
3. `llm_fitting/figures_substantive_2026-11-27/fig3_twotimescale_rivals_ablation.png`
4. `llm_fitting/figures_substantive_2026-11-27/fig4_departures_and_concentration.png`

Answer ONLY:
1. **Verdict:** `[DONE / PNAS-READY]` (diminishing returns reached) OR `[ONE MORE FIX NEEDED]`.
2. **Remaining `[MUST FIX]` flaws (if any):** Only genuine scientific/data errors or clear visual collisions — NO nitpicks or wishlist redesigns.
3. **One-line caption check:** Any single mandatory disclosure that must appear in the markdown captions (e.g., Instagram* censoring apparatus, interval definitions, denominators).
