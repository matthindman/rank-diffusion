## Review: the rival benchmark is sound in outline, but it needs one structural fix before it is fair

I read the benchmark scoring code (`round3_gold_benchmark.py`, `parsimony_ablation_g2.py`, `parsimony_fit_helper.py`) and the October `null_worlds.py` before writing this. The full review and an execution plan are in the plan file. Nothing has been built or run, and I couldn't submit the plan for approval because that tool isn't available in this session.

**The fix: put every rival in the same observation layer.** As proposed, R3 gets the platform's short-run noise layer, but R1 and R4 don't, and no rival gets absence (weeks an entity is missing from the data). That decides the h=1–4 forecasts and the rank scores before any dynamics are compared. Instead, give every level-space rival (R1–R4 and the new R7 below) the same layer: rank-homogeneous φ, V̄_ξ and σ̄_obs, plus absence (a_abs, b_abs). Estimate it with `cr.estimate_common` on the same training prefix, and count its scalars in each arm's total. The rivals then differ only in their long-run (lasting) dynamics, which is the actual question. Absence describes how the data were collected, so apply it to R5 and R6 too.

**1. Is each rival fair?**
- **R1 Gibrat:** R1a is a strawman. The 1-week SD is mostly short-run noise, so the ladder blows up by construction. Use a single R1 = Gibrat + the shared layer, with σ_rw from the slope of the long-run variogram over h ∈ [13, min(26, ⌊T0/3⌋)] so the 36-week FB prefix stays stable. Estimate it on the permanent-rank cohort with absence penalties, not on top-K survivors: conditioning on staying in the top K truncates the increments.
- **R2 AR(1):** the pooled lag-1 ρ̂ is biased down by white observation noise and by Nickell bias on short prefixes, so the model reverts too fast. Use AR(1) + white noise, with ρ̂ = γ̂(2)/γ̂(1) or a variogram fit, and a 1-state Kalman filter at T0. Its Goal 1 ladder stability is automatic once μ_i = L0, so report it as mechanical, not as a success.
- **R3 firm (Gabaix):** fine if β = 0.20 is labelled as a value carried over from firms (the data give 0–0.09, §2z-da). In practice ḡ has almost no effect: scoring is relative to the top-K median, and the floor sits near rank 4K with a relaxation time of decades. So don't claim the Gabaix drift was tested.
- **R4 Atlas:** without the shared layer it is a strawman at short horizons. With it, R4 is a nested version of our own model: `P6_minimal_6sc` / `A6_analytic_drift` with s_vol = 0 and no jumps. Label it as nested, not as an independent rival. The useful contrast is R1 against R4: the same model with and without the rank drift that holds the ladder.

**2. Calibrating R5 and R6**
- **R5 neutral copying:** raw interactions are the wrong M, because the model copies discrete choices (posts or comments), which FB interactions are not.
  - Set M_eff from one declared moment. Under Wright–Fisher, Var(Δ log c) ≈ 1/c, so match the long-run variance at rank K: c_K = 1/σ²_K. Scale the observed starting ladder to that count.
  - Set μ from the incumbents' common slide, since E[Δ log c] ≈ log(1−μ). Newcomers enter at count 1, far below a panel cut at 4K, so their share can't be measured.
  - It then predicts β = 0.5 and a frozen head. That is the textbook neutral failure, not a calibration bug. Keep the raw-M version as one robustness line.
- **R6 Iñiguez et al. (2022):**
  - **Model:** each element, each week, either moves to a uniform random rank in [1, N] (probability τ) or is replaced by a newcomer at that rank (probability ν). N = 4K, list size K.
  - **Calibration:** fit (τ, ν) to the paper's own two observables, mean rank flux F and mean rank change C, at the weekly step.
  - **Before coding:** check the paper's Methods equations. I described the model from memory and haven't verified it against the paper.
  - **R6b:** add a variant calibrated on 13-week block means, because the weekly calibration is bound to overstate annual turnover.
  - **Expected failures:** say up front that rank-only dynamics already failed the boundary test (2.4–3.6, §2z-cv) and that calibrated random jumps were already excluded (§2z-dc).

**3. One missing classic rival:** heterogeneous fixed growth rates (fitness: Bianconi–Barabási, Luttmer), as Gibrat + shared layer + g_i ~ N(0, σ_g²). It is the textbook explanation for persistence, and the paper's persistence and asymmetry results are measured against it. Reuse the existing calibration in `r12_hetgrowth.py` (§2z-dq).

**4. Scoring traps**
1. **One code path.** Wrap each rival so it returns the same `{X_cond, R, S, exited}` output as the reference forecaster and is scored by `_eval_origin_arm` unchanged. Each ensemble member computes its own top-K median and total with absence applied.
2. **Point forecasts.** `kal_mae` calls `_analytical_kalman_point`, which the rivals don't have. Use each model's own conditional mean, and also report ensemble-median MAE for every arm, including the reference arms.
3. **Replaced entities.** R5 and R6 replace entities, so pass `ids` into `structure_stats`, and use the reference forecaster's surviving-clone rule for `X_cond`.
4. **Starting ladder.** `deconvolve_starting_ladder` uses our model's noise split. Each rival should deconvolve under its own noise model, and none should inherit the c = 0.96 start.
5. **Training prefix only.** Refit every rival scalar, shrinkage target and shared-layer scalar on X[:T0] at each origin.
6. **Seed pairing.** Common seeds don't reduce variance across different model families. In Goal 1, compare where the data fall in each arm's 20-seed band. In Goal 2, the origins are the valid pairing.
7. **Blow-ups.** Gibrat-type worlds over 213 weeks hit the `clip(X, 0, 40)` in the share calculation. Report max_X and the fraction clipped, and use medians over seeds (§2z-du rule).
8. **Scalar counts.** Count the shared-layer scalars in every arm, or the parsimony comparison will favour the rivals.

**Before the real run:** run a planted-recovery check on every calibrator (simulate with known scalars, then recover them). That is the most direct defence against a strawman charge. The work would go in a new run folder that imports the existing scoring code without editing it.

The plan file is `~/.claude/plans/pre-implementation-review-fai-zazzy-lark-of-bf7d8b2a-2513-4058-807a-b622bff626a0.md`.
