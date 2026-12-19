# Independent PNAS foundation review — December 17, 2026

**Overall verdict: Ready for manuscript drafting, with a strong scientific foundation and several substantive corrections needed before submission.**

I reviewed the requested documents, visually inspected all four figures, and independently checked key calculations against the saved development JSONs and estimation code. This was a read-only audit. No sealed data or external drives were accessed.

## 1. Overall readiness as a PNAS paper foundation

**Yes.** The project now has a credible foundation for a compelling PNAS research article. Its scientific contribution is substantially stronger than the familiar observation that stable aggregate distributions coexist with considerable individual mobility.

The strongest contribution is demonstrating that **the same stochastic framework can account for much of collective turnover and predict individual uncertainty, while exposing systematic departures from homogeneous random growth.** That combination gives the paper both methodological coherence and substantive significance.

Three results particularly strengthen the case:

- The two-timescale forecasting dilemma in Fig. 3A provides an unusually intuitive demonstration of why conventional random growth is inadequate.
- Persistent individual volatility heterogeneity connects a measurable empirical regularity to substantial improvements in predictive calibration.
- Reddit's asymmetric decline and volume-driven deconcentration provide genuine discoveries that the stationary benchmark cannot explain away.

Figures 1–4 form an effective intellectual progression. Figure 3 supplies the methodological argument, while Figure 4 supplies the strongest substantive payoff. I would preserve this architecture.

A skeptical editor will raise two principal objections.

**First, how much has the model actually explained?** The observed ladder is supplied, its maintenance is explicitly engineered, and several important structural predictions remain imperfect. The paper must distinguish conditional reproduction, successful independent predictions, and informative failures.

**Second, how general is the result?** Four panels represent three platforms and two substantially independent platform families. Instagram is query-censored, and repeated development evaluations have informed model selection. Prospective confirmation remains the principal opportunity to raise the paper's scientific ceiling.

Neither objection warrants delaying drafting.

## 2. Audit of the five core stylized facts

### Finding 1 — Rare oversized swings and collective turnover

**[AGREE WITH REFINEMENT]**

The overtaking result is exceptionally persuasive. The established-cohort exit decomposition and persistence of heavy-tailed changes over 26–52 weeks are compelling empirical findings.

The stronger assertion that rare swings *govern* turnover outruns the identification. Track A changes short-run noise as well as lasting movement. More importantly, I verified that the smooth-variance ablation `A3_s2var` actually **overpredicts** weekly departures on Facebook and both Reddit panels. Its decisive failure concerns stratified forecasting and rank-1 stability.

The defensible discovery is the tension between matching typical movement and simultaneously reproducing turnover and forecast distributions. Strictly permanent jumps remain one successful representation of that tension.

### Finding 2 — Being big does not make you safe

**[AGREE WITH REFINEMENT]**

The Reddit portfolio test is strong. Estimated exponents of 0.042–0.120 are substantially below the independent-item benchmark of 0.50. The paired ladder-spacing counterfactual is particularly valuable because it isolates geometry while holding dynamics fixed.

However, all four Reddit exponent intervals in Fig. 2A exclude zero. Large communities exhibit **weak diversification**, and the evidence does not establish its complete absence.

Preserve the distinction between item-count scaling, lasting volatility scaling, and rank-dependent short-run noise. The Comments recovery result and the firm-like rival's local forecasting victories reinforce that distinction. [MODEL_STATUS §§2z-dj, 2z-dk, 2z-dq](llm_fitting/MODEL_STATUS.md)

### Finding 3 — Persistent declines and the production-channel divide

**[AGREE WITH REFINEMENT]**

This is the strongest original substantive finding. Reddit's positive asymmetry survives co-movement uncertainty, multiple origins, and meaningful sensitivity checks. The additive attribution of approximately 71% and 64% of asymmetry to volume is especially informative.

Three qualifications matter:

- The approximately threefold persistence comparison comes from the earlier homogeneous null in §2z-ds. The current Common-S2 excesses imply approximately **3.3× on Comments and 6.9× on Submissions**. Lead with \(D\), which is more stable and directly interpretable.
- Producer organization remains confounded with platform family.
- The permutation test undermines the decline-run evidence for a hidden state. It cannot exclude every possible hidden-state process.

The volume-retention correlations are small but independently informative. Describe their magnitude alongside their statistical discrimination.

### Finding 4 — Holding rank 1 does not mean holding your share

**[AGREE]**

This is the clearest result for a broad scientific audience. The re-selected head-share decline resolves the obvious survivor-selection objection, and the multiplicative decomposition into posting share and relative karma per post is excellent.

The claim is strongest when restricted to recorded activity. The arithmetic identifies the contribution of volume without establishing user migration, moderation effects, or algorithmic causation.

One conceptual qualification is warranted. Stationarity implies distributional stability in expectation. It does not require newcomers to replace exactly 100% of incumbent losses in every realization. The matched simulation trajectories provide the appropriate benchmark.

### Finding 5 — Volatility is more predictable than direction

**[AGREE WITH REFINEMENT]**

Persistent volatility heterogeneity is arguably the most convincing empirical justification for the model architecture. The quiet-stratum forecast deterioration of up to 19.43% is substantial and scientifically meaningful.

The directional-predictability conclusion is less directly established than the volatility result. Present it as a demonstrated forecasting limitation within these benchmarks.

Figure 2C also needs an important statistical correction. The reported Poisson placebo of 0.00–0.04 measures estimated \(s_{\mathrm{vol}}\), whereas the plotted empirical quantities are correlations. Those statistics cannot share a comparison axis. The underlying volatility finding survives this correction. [MODEL_STATUS §2z-dy](llm_fitting/MODEL_STATUS.md#L14390)

## 3. Scrutiny of the central methodological claim

**The bounded empirical claim is earned. The unrestricted minimality claim is not.**

I would endorse the following interpretation:

> Among the literature benchmarks and nested simplifications evaluated, the nine-scalar model provides the strongest demonstrated combination of structural fidelity, stratified forecast calibration, and parsimony on these development panels.

The two suites complement one another effectively.

| Evidence | Scientific conclusion |
|---|---|
| Suite A, 14-arm ablation | Nine scalars retain the parent's forecasting performance under the stated point-estimate criterion. |
| Suite B, Display 1 | Neither tested single-timescale calibration handles weekly and long-horizon uncertainty satisfactorily. |
| Suite B, Display 2 | The implemented classic rivals exhibit substantial, characteristic failures. |
| Augmented neutral copying | Adding transient dynamics repairs much short-run calibration, yet serious Reddit departure and long-horizon failures remain. |

The crucial concession is that **P4 does not dominate every competitor structurally**. It places 8/24 structural observations inside simulation bands, compared with 10/24 for augmented Gibrat. Its head shares exceed observations on all three clean panels, and Submissions top-10 turnover is 0.133 [0.07, 0.23] against 0.300 observed.

Its advantage lies in the joint performance profile. The six-scalar augmented comparators remain serious competitors, especially `R3`, whose 52-week Comments errors improve by 2.9% in the outer stratum and 5.6% among high-volatility outlets.

The [December rival report](llm_fitting/runs/2026-11-25_common_model/rival_models_2026-12-10/RIVAL_MODELS_3PANEL_REPORT.md) handles these concessions considerably better than the manuscript scaffold.

**The largest juxtaposition vulnerability is Table 1.** Its Panel A still reports October's Submissions-only null worlds, despite the surrounding Results and Fig. 3 presenting December's three-panel implementations. This invites a damaging apples-to-oranges criticism. I independently verified that P4's common forecasting cells agree across the November and December JSONs to numerical precision. The underlying benchmark is sound, and the presentation needs reconciliation.

## 4. Accuracy of the model descriptions

The scalar accounting is fundamentally correct.

| Model | Assessment |
|---|---|
| `Common-S2` / `M0_R6` | Twelve estimated scalars with jumps active, including separate noise slopes, lasting size dependence and buffer attrition. |
| `P4_m3_9sc` | Correctly removes attrition, sets \(\beta=0\), and ties the two short-run slopes. Retains empirical innovations and iterative drift refinement. |
| `C2_9sc_pure_param` | Uses Gaussian innovations and analytical Atlas drift, with a meaningful structural cost on Reddit Comments departures. |

I would avoid calling C2 a completely closed-form Gaussian SDE. It remains a weekly jump process conditional on an empirical ladder. Furthermore, the [combination-fitting code](llm_fitting/runs/2026-11-25_common_model/round10_council/parsimony_combo_check.py#L36-L125) reuses band and jump-gap diagnostics from the empirical-innovation fit. The experiment establishes that Gaussian simulation innovations and analytical drift retain forecast accuracy. A fully independent, purely analytical estimation pipeline is a stronger claim.

The [numeric registry](paper/keynumbers_9sc.tex#L126-L167) correctly distinguishes several quantities that the prose conflates. My independent calculations confirm:

- Mean CRPS changes of −0.01% and −0.19% average **17 all-cohort cells**, with 119 overlapping cells audited for subgroup performance.
- Maximum upper bounds are **2.13% for P4 and 2.36% for C2**. Figure 3C displays bounds belonging to the worst *point-estimate* cells.
- P4 passes the stated point rule but fails the stricter promotion rule.

Likewise, Fig. 3D's 0.868–0.963 range supports comparatively strong calibration. Its assertion of nominal calibration everywhere is excessive. Four of 98 cells fall outside its own shaded 0.85–0.95 region.

## 5. Prioritized action list

### [MUST FIX / HIGH-VALUE SUBSTANTIVE]

1. **Bound the central claim.** Establish minimality within the tested simplification sequence. Foreground P4's structural misses, Instagram rank-1 churn of 0.775 versus 0.392 observed, and augmented competitors' genuine successes.
2. **Replace Table 1's obsolete rival comparison** with the December benchmark. Correct the smooth-diffusion exit claim and distinguish parent-based ablations from direct P4 reductions.
3. **Reconcile statistical definitions across figures and prose.** Prioritize the Fig. 2C placebo and bidirectional split-half calculation, Fig. 3 denominators and uncertainty, and Fig. 4's differing annual-share denominators, asymmetry baselines and Instagram window length.
4. **Make model complexity and evidence status explicit.** Declare the starting ladder, fixed jump convention, empirical refinements, conditional development origins and full-era Facebook noise floor. Complete canonical logging and direct P4/C2 Gate v1 evaluation before claiming adoption or prospective superiority. The canonical record currently ends at [§2z-eb](llm_fitting/MODEL_STATUS.md#L14529).

### [LEAVE ALONE / DO NOT SCOPE-CREEP]

- Additional rival families, exhaustive searches below nine scalars, and further development optimization.
- New latent regimes, alternative filters, or additional timescale experiments.
- Causal investigations of Reddit moderation, user migration, or algorithm changes.
- Figure redesigns, package changes, and unrelated repository engineering.

**Bottom line:** Begin drafting. The paper has a persuasive scientific argument, a strong empirical centerpiece, and a credible methodological contribution. Its greatest remaining opportunity is prospective validation. Its greatest avoidable risk is claiming universal minimality and exact structural success when the more carefully bounded results are already compelling.