The audit is done and nothing was modified: I read the suite, the report, both result JSONs and the `common_rankdiff.py` functions the suite calls. The main results: **R3's Goal 2 results come from a bug and need a re-run.** **Goal 1 does not separate P4 from R1–R4.** Several "on all 3 platforms" claims don't hold against the 20-seed bands.

## 1. Fairness and implementation, per rival

| Rival | Verdict |
|---|---|
| `R0_rw_raw` | Implemented correctly. It is deliberately naive: its step size is the 1-week change, which includes short-run noise. Call it a calibration strawman, not a serious rival. Blowup confirmed (hd 0.98–1.00, maxX 31–39). |
| `R1_gibrat_core` | Implemented correctly. Its Goal 2 loss is real but small (see §2c), and its Goal 1 failures are mostly shared with P4. |
| `R2_ar1_fixedhome` | Implemented correctly; the finite-sample variance formula checks out. The 1-year collapse is real and statistically clear (RC +31.3% [+27.9, +34.7]; RS +28.9% [+21.8, +36.1]; head +44% to +50%). Departure starvation is confirmed by the bands. |
| `R3_firm_gabaix` | **Goal 1 is fine. Goal 2 has a bug** (§2a). |
| `R4_atlas_smooth` | Implemented correctly, with the same 6-step drift polish as P4. Same caveats as R1. |
| `R5_neutral_wf` | Implemented correctly. The structural failures are genuinely what this model family does: rank 1 frozen (r1 = 0 with a zero-width band), head-vs-body turnover inverted on all 3 panels, departures 10–25× too low. |
| `R6_iniguez_flux` | Implemented correctly. I checked whether absence was counted twice in its calibration; it was, but the effect is negligible (only about 1–4% of exits are absences). Top-10 turnover of 1.000, departures 5–6× too high, and the failure on its own rank metrics (fBrier 0.186–0.215 vs 0.062–0.092, which I verified) are all genuine. |

## 2. Substantive issues

**a. Bug in the R3 Goal 2 forecaster.** At `rival_models_suite.py:864` the code does `L = filt["L_hat"] + last_pmean`. But `cr.filter_endpoints` already adds `last_pmean` to `L_hat`, and the standard forecaster used for P4 uses `L_hat` as is. So every entity's level is shifted up by the top-K median.
- As a result, `sigma_L_of` clips every entity to the head level, and the whole body gets the smallest lasting volatility.
- That accounts for R3's long-horizon coverage collapse (cov90 0.80–0.85). It also makes R3's long-horizon mean CRPS look too good (RS h52 −0.2%, RC h52 +1.1% with a band that includes zero).
- Withdraw report item 4's coverage claim and every R3 Goal 2 number until R3 is re-run.
- R3's Goal 1 is unaffected, because it simulates in absolute levels.

**b. Goal 1 does not discriminate P4 from R1–R4.** I counted the metrics where the empirical value falls inside each arm's 20-seed [q05, q95] band (8 metrics × 3 panels):

| Arm | P4 | M0 | R1 | R2 | R3 | R4 | R0 | R5 | R6 |
|---|---|---|---|---|---|---|---|---|---|
| In band (of 24) | 8 | 9 | 10 | 8 | 8 | 7 | 1 | 0 | 0 |

P4's own banded misses need a paragraph in the report:
- head share on all 3 panels (RS 0.499 vs 0.356);
- departure rate on FB (0.044 vs 0.033) and RC (0.0127 vs 0.0159);
- FB k64 turnover (0.241 vs 0.315);
- RS top-10 turnover (0.133 vs 0.300); R1, R2 and R4 all come closer on this one.

**c. Failure claims the bands don't support:**
- **R2, "rank-1 churn inflated on all 3":** fails on RC. The band [0.023, 0.253] contains the empirical 0.028. True on FB and RS only.
- **R4, "explodes rank-1 churn on all 3":** fails on FB. The band [0.434, 0.765] contains the empirical 0.518. True on RC and RS only.
- **R3, "destroys the head-vs-body turnover gradient":** only discriminating on RC. P4 also misses on FB (+0.027 vs +0.078) and on RS (+0.044 vs +0.017).
- **R1, "inflates FB head share":** P4 also misses this one (0.270, band [0.245, 0.290], vs 0.229).

**d. R1/R4 vs P4 is a nested ablation, not a failed rival family.** P4's lead is statistically clear: the lower 90% bound is above zero in almost every cell. But it is small, +1–5% overall and +6–12% in the head.
- The gap is largest at h=1, where R1 and R4 give identical results. So at short horizons the gap comes from the noise layer, not the dynamics.
- The layers also differ in more than P4's 3 extra parameters: P4 draws shocks from the observed residuals (`innov_mode="empirical"`) and uses robust/meta moments, while the rivals use Gaussian shocks and variance moments.
- So "our exact shared layer" (report item 5) overclaims, and the losses can't be attributed only to b_T, c_J and s_vol.

**e. R5 and R6 never got the shared noise layer.** The report's own section 1 says rivals need that layer to be treated fairly at h=1–4. R5's h=1 coverage (0.20–0.42 overall, 0.05–0.16 in the head) partly reflects that. Its structural failures stand regardless.

**f. R6 X-CRPS magnitudes.** The mapping to activity levels inflates numbers like +1646%. Lead with log-rank CRPS and fBrier for R6, and footnote the +269% aggregate. A referee may also ask why the share parameter is the panel's K/N (1/4) rather than the share of the whole platform; the qualitative result won't change.

**g. Minor points:**
- "Zero hardcoded parameters" is wrong: β = 0.20 is imported from the firm literature, R6 uses 4 substeps per week, and R5 tracks at most 2N entities.
- `M0_R6` here does not exactly reproduce the earlier parsimony run. Its boundary ratio differs: 1.024 / 1.025 / 1.013 here vs 1.015 / 1.013 / 0.996 before. P4 does match exactly.
- Whether R3's reflecting floor binds below rank K late in the Reddit panels isn't logged.
- The aggregate means count overlapping strata (all, rank and volatility) together.

## 3. Sign-off

**Ready for PNAS with light wording changes:**
- R0 (labelled as a strawman);
- R5's structural failures;
- R6's loss of head persistence and its failure on its own rank metrics;
- R2's long-horizon collapse and departure starvation;
- P4's small but statistically clear Goal 2 lead over R1 and R4.

**Needs rewording:**
- the R1 and R4 narratives (frame them as nested ablations, and say Goal 1 doesn't separate them from P4);
- the R2 and R4 "all 3 platforms" claims;
- the R3 gradient claim;
- "exact shared layer" and "zero hardcoded";
- a paragraph on P4's own misses.

**Needs a re-run:** R3's Goal 2, after the one-line fix. Optional sensitivity runs would show what drives the gaps: R1/R4 with P4's shock distribution and rank-scaled noise (b_T), and R5 with the shared noise layer.

Next steps are in the plan file and are waiting for your go-ahead. They are: write this audit into the empty `POSTRUN_OPUS_5_5.md`, fix line 864, re-run R3's Goal 2 (needs your approval because it's a new simulation), revise the report, and add a dated MODEL_STATUS entry.
