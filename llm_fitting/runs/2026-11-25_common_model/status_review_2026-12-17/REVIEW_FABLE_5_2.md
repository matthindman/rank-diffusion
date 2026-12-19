# Independent status and PNAS foundation review — 2026-12-17

The audit is complete and read-only: nothing in the repository was edited, no sealed path was touched, and nothing was rerun. I read the six core documents and all four figures, and recomputed headline numbers from the Suite A and Suite B result JSONs. I also checked `common_rankdiff.py`, `MODEL_STATUS` §2z-dc, `GATE_LEDGER.md` and the held-out protocol draft. I did not check the SI template or the Finding 3–4 numbers against their run outputs.

## 1. Overall readiness

Yes as a foundation, provided the model claim is narrowed before prose is written. The empirical package is publishable; the modelling headline is stated more strongly than the evidence supports.

- **Strongest contribution:** five regularities measured on permanent-rank strata with nulls and explicit refusals. They come with a moment-identified stationary benchmark that makes the departures measurable (Reddit's decline asymmetry, head deconcentration).
- **Objection 1: everything is in-sample to model selection.**
  - About ten architecture rounds were chosen on the same four panels and five origins used to score rivals.
  - Origins overlap heavily (Reddit 20 weeks apart at h=52; Facebook 6 weeks apart at h=26), so the n=5 "90% UB" values are not independent evidence.
  - The 3–4% margins over augmented rivals are within plausible selection optimism. The +14% to +269% margins over off-the-shelf rivals are not.
- **Objection 2: "unified macro + micro" is thinner than the headline.**
  - Macro: with the ladder as input, `P4` puts the empirical value inside its band on 8 of 24 structure cells; the 6-scalar Gibrat-plus-layer gets 10. Fig. 2B's model bands miss about half of the eight plotted points.
  - Micro: forecast skill comes from a permanent–transitory state-space layer, which is textbook. Once rivals borrow it, all sit within 2.7–4.2%, neutral copying included.

## 2. The five findings

1. **Finding 1 — [AGREE WITH REFINEMENT].** Overtaking exits and heavy tails to 52 weeks are robust.
   - A pooled Var/IQR ratio cannot separate rare jumps from persistent between-outlet differences in lasting volatility. I did not find that alternative tested.
   - At 2%/week, about 65% of outlets take at least one jump per year. `P4`'s fitted jumps carry 51–64% of top-K lasting variance on Facebook and Reddit, and about 93% on Instagram. "A small minority of oversized moves" holds at the weekly scale only.
   - "Ruling out local swaps (`0.88`)" is not what §2z-dc records. It gives `0.88 (0.35–1.70)`, "erratic", inside the data's interval. Only random rank jumps (`1.56`) are excluded.
2. **Finding 2 — [AGREE WITH REFINEMENT].** The Reddit portfolio test is the solid part.
   - "Lasting volatility is scale-invariant" misdescribes `P4`. Jump size scales as exp(b_T·(z − z_K)), so lasting variance at K/64 is roughly half to two-thirds of its value at K on Reddit.
   - b_T rose when β was dropped (Comments `0.062 → 0.091`), so size dependence moved into the jump term.
   - The geometry counterfactual is run on Submissions, the one panel with no empirical head gradient.
3. **Finding 3 — [AGREE].** This is the best non-mechanical result. Keep the hypothesis framing: one 2019–22 epoch, two platform families.
   - Fig. 4A uses different windows per platform, so lead with the matched-settings R19 numbers.
   - Fig. 4B's title ("decides") is more causal than the text.
4. **Finding 4 — [AGREE WITH REFINEMENT].** The arithmetic is sound and the post-share identity is the real content; rank ≠ share on its own is unsurprising.
   - It rests on one platform and one epoch, and the top-10 losers carry 66% of the drop, including a ban.
   - Text and Fig. 4 disagree on the same quantities: `11.3%` vs `11.5%`; `7.0→1.8%` vs `7.3→2.0%`; `196` vs `198` weeks; `50.2→34.0%` vs `51.1→35.6%`.
5. **Finding 5 — [AGREE WITH REFINEMENT].** Volatility temperament is the most robust cross-platform regularity; removing it pushes 83 of 119 cells past +2%. The forecast wins are against weak baselines and were scored on the 12-scalar parent, not `P4`.

## 3. The central claim

It is earned only in a narrower form.

**Earned:** off-the-shelf families (one-state walk, fixed-home AR(1), neutral copying, rank flux) fail by margins no selection effect explains.

**Not earned ("no smaller model"):**
- `R1` (6 scalars) loses 2.9% on forecasts and has more structure cells in band than `P4`.
- `P5` (8 scalars) has mean `−0.03%` and exceeds +2% in only 4 of 119 cells, all Comments at h≥26, maximum 3.2%. The 9→8 cliff is a Reddit structure result (rank-1 churn, departures), not a forecasting one.
- Necessity of c_J and s_vol was tested from the 12-scalar parent, and absence from the 8-scalar arm. None was tested from `P4`.
- The no-jump arm's Instagram `r1 = 0.814` is listed as a failure while `P4`'s own is `0.775`.
- No single object does both jobs. `P4` carries the 7-knot drift refinement and the 4,096-point shock pool; the pure `C2` halves Comments departures.

**Concessions.** `SUBSTANTIVE_INSIGHTS` states them well, and its refusals section is a real asset. The tex under-weights them:
- `R3`'s win on Comments h=52 outer/high-vol is absent from R3.2.
- Table 1 Panel A is still the October Submissions-only benchmark (rival scalar counts 1–2, not 4–6), while the text and Fig. 3 cite December Suite B.
- Table 1 says "Reproduces" against 8/24.
- Fig. 3B's "lose on their own turf" is wrong: endpoint forecasting is not those models' turf.
- Fig. 3D's "Only" is wrong: the parent is equally calibrated, and `P4` has 4 of 98 cells above the shaded band.
- `Gate v1` is the program's own adoption rule and `P4`/`C2` have not run it. The parent trails persistence on Submissions (`0.178` vs `0.165`).

**Juxtaposition vulnerabilities:**
- The suites use different references (parent vs `P4`) and panels (4 vs 3). The `R1`→`P4` gap bundles three scalars with empirical innovations and robust moments.
- Suite A is called "strictly prefix-trained" and Suite B "conditional on the cached roster and full-window Facebook floor", yet both share those caches.
- `−0.01%` is the mean of the 17 all-cohort cells; the 119-cell mean is `−0.11%`. The tex attaches it to 119.
- Neither suite is in `MODEL_STATUS` or `GATE_LEDGER`, and both are untracked in git. `PROGRAM_STATE` stops at 11-26, and the held-out protocol draft does not name `P4`.

## 4. Model description

The scalar tally is consistent across documents, and the fitted parameters confirm β=0, tied slopes and λ_exit=0. The gaps are in what is declared as fixed:

- **Undisclosed conventions:**
  - the jump activation switch (`JUMP_MIN_SHARE = 0.20`; the protocol draft says "11–12 scalars", so `P4` is 8–9);
  - the h≤13 robust window;
  - φ on a 13-point grid (`0.93` on three panels);
  - the jump rank law inherited from b_T and capped at K;
  - the Facebook Spec-B floor as a measured input.
- **Naming:** "nine-parameter model" should read "nine estimated scalars" wherever the ladder, drift refinement and shock pool are also in play.
- **Uncommitted edit:** `common_rankdiff.py` has an uncommitted `jump_dist` change. Confirm it is bit-identical and commit it before any freeze.

## 5. Actions

### [MUST FIX / HIGH-VALUE SUBSTANTIVE]

1. **Re-scope the claim (wording only).** Off-the-shelf models fail decisively; among two-timescale models, the 9-scalar specification is the smallest found that also holds Reddit departures and rank-1 stability. Drop "minimal complete", "no smaller model", "razor-sharp", "own turf" and "Only". Call the passing layer a standard permanent–transitory layer.
2. **Close the record.** Run `Gate v1` on `P4` and `C2` and log it, append §2z-ec/ed, commit the Round 10 and rival folders, and name `P4`/`C2` in the held-out protocol draft. Either run the three `P4`-base ablations (c_J, s_vol, absence) through the existing harness, or say in the main text that they were measured from the parent.
3. **Correct the size-dependence description.** Report model-implied total lasting variance by rank, and say "scale-invariant diffusive core; jumps attenuate toward the head".
4. **One suite per display, one number per quantity.** Rebuild Table 1 Panel A from Suite B. Fix 17 vs 119, the Fig. 4 vs text numbers, the Instagram rank-1 double standard, and the "+2.7%" figure (it belongs to neutral copying plus layer, not the three rivals the tex lists).
5. **State uncertainty and macro fit plainly in the main text.** Overlapping origins make the UBs descriptive. Give 8/24 with the named misses, and `R3`'s Comments win.

### [LEAVE ALONE / DO NOT SCOPE-CREEP]

- New rival families (Yule/Simon, novelty decay, per-entity state-space), uncapped neutral copying, rank flux plus layer.
- Further model rounds: `S3`, two-timescale passing, Instagram rank-1 churn, Submissions head share.
- Resolving Instagram's sign, profiling λ_J, or separating permanent from fading jumps.
- Figure redesign beyond the title and number fixes above.
- Promoting `P4` to primary: keep the 12-scalar parent primary with `P4` as registered comparator.
- Any held-out contact before the protocol is frozen and you name the dataset.

Because this session was read-only, no dated `MODEL_STATUS` entry was appended. A copy of this review is saved at `/Users/hindman/.claude/plans/independent-project-status-sharded-comet-of-b06833c7-5107-4f95-b097-aeae838470c0.md`.
