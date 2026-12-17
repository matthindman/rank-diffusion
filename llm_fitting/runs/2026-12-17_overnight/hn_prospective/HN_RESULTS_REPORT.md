# Hacker News prospective test: results (registered evaluation, one pass)

- **Run.** 2026-12-17, 21:18–21:23 JST. Operator: Claude Opus 5.5 (Anthropic), main session of the overnight push.
- **Protocol.** `PROTOCOL_HN_PROSPECTIVE_2026-12-17.md`, committed at `a8cc0a6` before any Hacker News data was downloaded. Its amendments A1–A6 (§8) and the frozen runner were committed at `68d25f8` before any registered-window value was seen.
- **Run command.** `run_hn.sh`: the intake gate, then `scripts/heavy_lock.py -- python -u hn_runner.py PANEL OUT`.
- **Archive.** `out/` holds `hn_results.json`, `rival_g1_hacker.json`, `intake_report.json`, `runner.log`, `HN_TABLES.md` (formatted by `make_hn_tables.py`, which computes nothing new), and the post hoc files `hn_posthoc*.json`.
- **Hash check.** All 12 frozen files matched their registered sha256 at start (`hashes` in `hn_results.json`). The model module is `frozen/common_rankdiff.py` = `fdaf0be:llm_fitting/common_rankdiff.py`.

**Evidence tier.** This is a registered prospective evaluation on a platform family the program had never touched: web outlets (domains) on Hacker News, 212 weeks, K = 320. It is the only out-of-family, outcome-unseen test of the paper's model. Every architecture choice was frozen beforehand on the four development panels. Hacker News 2018-12…2022-12 is now CONSUMED and is DEVELOPMENT from 21:23 JST.

## 1. Verdict

**6 of 13 registered predictions pass and 7 fail.** Of the three expectations, G2 passes, G1 fails and G3 is not adjudicated.

What transports to a new platform family:
- The model's **predictive intervals are calibrated**: 90% coverage 0.888–0.918 at all five horizons (H4).
- **Exits are overtaking, not death**: 99.4% of top-K departures (H1).
- **Rare jumps help forecasts at the head**: removing them costs +3.3% and +4.0% at h = 26 and 52 (H9).
- The **exit rate is reproduced within a factor of 1.2** (H10), and a smooth diffusion produces more exits than P4 (H11).
- P4 beats the program's empirical-random-walk baseline at every horizon (G2), and beats EWMA, no-change and rank-bin climatology by 15–95% on their native CRPS.

What does not transport:
1. **The augmented two-timescale rivals beat P4 on new data by 1.6–2.0% (H7).** This reverses the development margin of +2.9 to +4.2% in P4's favour (§2z-ed). The development margins were selection optimism, as both 2026-12-17 reviews warned.
2. **An AR(1) toward a fixed home beats P4 at every horizon (H6; −2.2% mean, −5.9% at h = 52).** P4 still beats the other three off-the-shelf models by 63–447%.
3. **P4's point forecast does not beat EWMA (H5):** it is lower at 3 of 5 horizons, by less than 1% either way. On log-rank CRPS P4 beats rank-bin climatology at 5 of 5.
4. **The 9-scalar P4 is not equivalent to the 12-scalar M0_R6 (H8): it is better, by 2.3%,** outside the registered ±2% equivalence band. The direction favours the simpler model.
5. **Gate v1 fails 0 of 5 splits (H12):** S2 relative error 0.713 ± 0.407 against persistence 0.290 ± 0.238. A post hoc decomposition (§6, D1) traces most of this to one moment. The weekly change rate of the rank-1 occupant is 0.08–0.23 in the data and 0.56–0.76 in the model. Without that moment, persistence still wins 3 of 5.
6. **Temperament is present but below the registered size (H3):** D1 = 1.91 against the required 2.0. It is well above the count-noise null's q95 of 1.35.
7. **Lumpy lasting change is not shown (H2b):** 13-week block-mean tail ratios are 1.16 and 1.26, against > 1.3 required. H2 passes on weekly increments (1.39, 1.35, 1.30), but a post hoc count-noise null (§6, D5) reaches 1.25–1.29 by itself, so most of that pass is story-count noise.

**The diagnosis (post hoc, §6).** Hacker News domain activity is almost entirely passing, count-driven noise. A compound-Poisson world with no lasting change reproduces all of the one-week increment variance (3.50 against 3.45). The lasting variance added over a year is about 0.3, against a passing level of about 3.0. On Reddit Submissions the passing level is about 0.12 and the lasting growth is about 0.56 (D2). On such a platform the shared two-timescale layer does the work:
- it gives calibrated intervals and large gains over naive forecasts;
- the lasting-dynamics specification that distinguishes P4 from its rivals has almost no signal to act on;
- a model that shrinks each domain toward its own history (R2) is slightly better.

The leader is a second, separate failure. `github.com` holds rank 1 in 184 of 212 weeks with about 250 stories a week. Its weekly noise (SD 0.23) is half that of its rank band. The model's noise is a function of rank, so it cannot give one entity a quieter week than its band-mates, and it swaps the leader 3–10 times too often.

## 2. Registered predictions, failures first

| item | claim | statistic | rule | result | verdict |
|---|---|---|---|---|---|
| H2b | lasting change heavy-tailed, passing variation averaged out | 13-week block-mean tail ratio at block lags 2, 4 | > 1.3 at both | 1.163, 1.265 | **FAIL** |
| H3 | persistent volatility temperament | D1 ratio; 20 compound-Poisson null worlds | ≥ 2.0 and > null q95 | 1.910; null q95 1.347 | **FAIL** (passes the null condition) |
| H5 | beats climatology | log-rank CRPS P4 vs rank-bin; Kalman point MAE P4 vs EWMA | P4 lower at ≥ 4/5 on both | log-rank 5/5; MAE 3/5 (1.0702 vs 1.0810, 1.0701 vs 1.0765, **1.0905 vs 1.0875**, 1.0922 vs 1.0989, **1.1135 vs 1.1122**) | **FAIL** (point MAE half) |
| H6 | beats the off-the-shelf literature | all-cohort X-CRPS, P4 vs R0, R2, R5, R6 | P4 lower at ≥ 4/5 against every one | R0 5/5, R5 5/5, R6 5/5, **R2 0/5** | **FAIL** |
| H7 | selection-optimism test | mean over horizons of all-cohort X-CRPS, rival vs P4 | every rival worse | R1 −2.04%, R3 −1.65%, R4 −1.65% (all better than P4) | **FAIL** |
| H8 | 9 scalars do the work of 12 | mean paired relative X-CRPS, P4 vs M0_R6 | within ±2% | −2.31% (P4 better) | **FAIL** |
| H12 | movement gate | Gate v1 S2 relative error vs persistence, 5 splits × 20 reps, 2,000 bootstrap draws | S2 lower on ≥ 3/5 | 0/5; S2 0.713 ± 0.407, persistence 0.290 ± 0.238 (S3 0.695 ± 0.472, 0/5) | **FAIL** |
| H1 | exits are overtaking, not death | immediate-crossing + 13-week-return share of departures | ≥ 0.85 | 0.994 (0.768 + 0.227) | **PASS** |
| H2 | lasting change heavy-tailed to a year | weekly-increment tail ratio at h = 13, 26, 52 | > 1.3 at all | 1.389, 1.346, 1.304 | **PASS** (see D5: count-noise null 1.25–1.27) |
| H4 | calibrated intervals | P4 exact 90% coverage, all-cohort | in [0.86, 0.94] at ≥ 4/5 | 0.906, 0.908, 0.918, 0.899, 0.888 (5/5) | **PASS** |
| H9 | jumps matter for the head | A3 vs M0_R6 head X-CRPS at h = 26, 52 | positive at both | +3.31%, +3.99% | **PASS** |
| H10 | turnover reproduced | P4 20-seed median weekly exit rate ÷ empirical | in [0.67, 1.5] | 0.1708 / 0.1425 = 1.20 | **PASS** |
| H11 | smooth diffusion over-produces exits | A3 vs P4 median weekly exit rate | A3 ≥ P4 | 0.1735 ≥ 0.1708 | **PASS** |

**Expectations** (scored, not paper claims):
- **G1 FAIL.** GBM is +0.6% worse than P4 at h = 1, where it was expected to be better. It is within ±5% at h ≥ 13 (−0.5%, +1.7%, −4.2%). Over all horizons GBM is −0.8%, a tie with P4.
- **G2 PASS.** P4 beats `RWemp` at 5 of 5 horizons (RWemp +28.2% mean; the IID variant +31.1%).
- **G3 NOT ADJUDICATED.** The frozen C2 constructor raised ZeroDivisionError at one or more origins: the Gaussian base fit switched jumps off. This is the registered A1 fallback. The runner does not log which origins. C2 ran in Goal 1 (E3).

## 3. Forecast tables (all-cohort; 5 strict-prefix origins 78, 98, 118, 139, 159; M = 39)

X-CRPS relative to P4 (%, + = worse than P4):

| arm | h=1 | h=4 | h=13 | h=26 | h=52 | mean |
|---|---:|---:|---:|---:|---:|---:|
| M0_R6 (12) | +1.7 | +1.5 | +2.9 | +3.2 | +2.8 | +2.4 |
| A2_svol0 (no temperament) | +8.8 | +7.6 | +7.5 | +8.2 | +10.5 | +8.5 |
| A3_s2var (no jumps) | +1.7 | +0.3 | +1.8 | +2.8 | +2.5 | +1.8 |
| R1 Gibrat + layer (6) | −0.2 | −2.3 | −1.4 | −1.9 | −4.5 | −2.0 |
| R2 AR(1) fixed home (5 + N homes) | −0.7 | −2.4 | −0.6 | −1.5 | −5.9 | −2.2 |
| R3 firm-like + layer (6) | −0.9 | −1.8 | −0.2 | −1.4 | −4.0 | −1.7 |
| R4 smooth Atlas + layer (6) | +0.1 | −2.0 | −1.0 | −1.6 | −3.7 | −1.6 |
| GBM (frozen gbm_ls_v1) | +0.6 | −1.5 | −0.5 | +1.7 | −4.2 | −0.8 |
| RWemp (j/40) | +35.2 | +27.6 | +28.5 | +26.5 | +23.2 | +28.2 |
| EWMA | +40.7 | +38.3 | +38.6 | +38.4 | +31.8 | +37.5 |
| no change | +92.5 | +80.2 | +81.5 | +79.6 | +76.1 | +82.0 |
| R5 neutral copying | +100.4 | +88.0 | +84.5 | +82.1 | +90.2 | +89.0 |
| R6 rank flux (rank-only) | +37.7 | +60.4 | +65.0 | +69.0 | +83.0 | +63.0 |
| R0 raw random walk | +65.1 | +170.3 | +410.1 | +646.2 | +942.9 | +446.9 |

The t90 bound on P4 vs each augmented rival includes zero at P4's worst horizon (upper bounds +0.1% to +3.5%). The rivals' advantage is small and not significant at any single horizon. But the registered rule was on the sign of the mean, and every rival's mean is negative.

**By stratum** (mean over horizons, relative to P4):
- P4 beats every augmented rival at the head (≤ K/16): R1 +7.3%, R2 +10.5%, R3 +9.3%, R4 +9.0%.
- The rivals win in the mid band (−2.7% to −3.2%) and the outer band.
- GBM beats P4 at the head (−4.3%).
- P4's head coverage is low: 0.81, 0.89, 0.93, 0.83, 0.82. Other strata are 0.85–0.94.

Native-space convention of the frozen harness (disclosed, not a deviation):
- Point baselines (no change, EWMA, rank-bin) carry degenerate ensembles, so their coverage is 0.
- X-space baselines (no change, EWMA, RWemp, GBM) are scored on log-rank as no change.
- Rank-bin is scored on X as no change.
- Each baseline is therefore informative only in its native space. H5 uses each in its native space.

## 4. Exploratory items and scope notes

- **X1.** D = +0.089: declines are more lasting than gains, the same sign as Reddit (Submissions 0.225), smaller.
- **X2.** Production channel: item count carries **0.35** (90% CI 0.32–0.38) of the variance of annual change in log points (3,764 entity-block pairs). Reach per item carries 0.65. On Reddit Submissions the same estimator gives 0.74 (dry-run reproduction, development data). Reading as stated in advance: on Hacker News, outlets' attention moves mostly through how far each story travels, not how many stories are submitted ("who makes the content"). On Reddit it moves mostly through volume ("who makes the posts").
- **X3.** The most-tenured rank-1 occupant held rank 1 in 184 of 212 weeks (5 distinct occupants). Its share of top-K points **rose** from 8.1% (first 52 weeks) to 11.2% (last 52). Reddit's leaders lost share over the same years (§2z-da, §2z-ct): r/AskReddit 11.3% → 4.9%.
- **X4.** Goal 1 in-band counts, of the 6 computable statistics:

  | arms | in band |
  |---|---:|
  | R1, R2, R3, A2, C2 | 3 |
  | P4, M0_R6, R0, R4, A3 | 1 |
  | R5, R6 | 0 |

  - Head share and the boundary ratio are NaN for the data, so every arm misses those two by the harness's counting. The frozen harness needs ≥ K entities with 0.75 presence in every 52-week block. Hacker News has 289–316 against K = 320 (D3). The K rule (mean presence ≥ 0.75 on the band (K/2, K]) did not guarantee that. This is a protocol design gap, disclosed here.
  - Rank-1 weekly occupant change: data 0.223, P4 0.773 [0.331, 0.911].
  - Turnover of the top K/4: data 0.188, P4 0.144 [0.116, 0.168].
- **Scope notes.** S1 did not fire (K = 320 by the rule). **S2 fired**: outer-band median weekly points are 8.0, below 10. Following S2, H2 and H3 are reported beside their count-noise null. The registered runner computed that null for H3 only; H2's is post hoc (D5). S3 did not fire: top-K points −6%.

## 5. Deviations and execution problems

1. **Download restart.** At about 21:00 three worker threads hung in SSL reads. I killed my own download process and restarted it. Completed months were skipped, failed windows were re-fetched, and nothing was lost: I1 has 0 failing windows, I3 has 0 conflicts. The restart is in `download.log`.
2. **Initial window size.** The protocol text says the adaptive windows start at 6 hours; the committed script starts at 12 (`WIN0 = 12 * 3600`). Windows are halved until `nbHits` ≤ 1,000 either way, and I1 confirms every window was complete. The difference changes the request count, not the data.
3. **Amendments A1–A6** (§8 of the protocol), all committed before the registered window was read:
   - A1: C2 fallback.
   - A2: `RWemp_iid` added beside the registered j/40 `RWemp`.
   - A3: GBM frozen at `gbm_ls_v1`.
   - A4: domain-id tiebreak.
   - A5: dependency hashes.
   - A6: dry runs on synthetic data and on Reddit Submissions, which reproduced Fig. 1C's tail ratios exactly.
4. **Head share and boundary ratio not computable** by the frozen harness on this panel (§4, X4; D3).
5. **H2's count-noise null was not computed by the runner,** although S2 fired. It was computed post hoc (D5).
6. **Schema check** (disclosed in the protocol): 52 stories from 2008-01-01, outside the window, displayed before registration.
7. **Concurrency.** Three development forks were running on the machine. The registered run took its heavy-job slot through `scripts/heavy_lock.py`. Swap stayed at about 280 MB throughout.

Nothing was re-run. No number in §2–§4 comes from a second pass.

## 6. Post hoc diagnostics (after the registered pass; exploratory; Hacker News is DEVELOPMENT)

Scripts: `hn_posthoc.py` (D1–D4) and `hn_posthoc_null.py` (D5); outputs `out/hn_posthoc.json` and `out/hn_posthoc_null.json`.

- **D1. What fails the gate.**
  - Mean relative error by moment over 5 splits:

    | moment | persistence | S2 | S3 |
    |---|---:|---:|---:|
    | coll1 | 1.14 | 3.91 | 3.92 |
    | displacement (dRank1/4/13) | 0.04–0.05 | 0.08–0.11 | 0.04–0.10 |
    | coll5, coll20 | ≤ 0.05 | ≤ 0.05 | ≤ 0.05 |

  - Empirical coll1 (weekly change of the rank-1 occupant) by split: 0.08–0.23. S2 simulates 0.56–0.76; persistence 0.22–0.40.
  - Recomputed without coll1, S2 beats persistence on 2 of 5 splits and S3 on 2 of 5. The failure is therefore not only the leader. On displacement too, the historical-mobility baseline is about twice as accurate, although every error is small: mean S2 relative error without coll1 is 0.03–0.12 per split.
  - This is a reading, not a re-score. H12 stays FAIL.
- **D2. Passing noise dominates.**
  - Within-domain variogram of week-demeaned X (153 inside-K domains with presence ≥ 0.5):
    - mean square 2.98 at lag 1, 3.15 at 13, 3.31 at 52, 3.62 at 130;
    - robust 2.17 → 2.42 → 2.66 → 3.14.
  - Same statistic on development panels:

    | panel | lag 1 | lag 52 | lag 130 |
    |---|---:|---:|---:|
    | Reddit Submissions | 0.12 | 0.68 | 1.63 |
    | Reddit Comments | 0.20 | 0.95 | 2.17 |
    | Facebook (lag 78 for the last) | 0.40 | 1.30 | 1.76 |

  - On Reddit and Facebook lasting change dominates within a year. On Hacker News the year's lasting increment is about 10% of the passing level.
- **D3. Block presence.** Domains with presence ≥ 0.75 in each 52-week block: 293, 316, 293, 289. K = 320. Presence ≥ 0.5: 548–655.
- **D4. The leader and the law of large numbers** (descriptive; hostnames appear only here):
  - `github.com`: permanent rank 1, 184 weeks at rank 1, median 249.5 stories a week, weekly noise SD 0.23 (deviation from a 13-week running median).
  - The next nine (`twitter.com`, `nytimes.com`, `youtube.com`, `theguardian.com`, `arstechnica.com`, `bbc.com`, `bloomberg.com`, `reuters.com`, `en.wikipedia.org`): 36–171 stories a week, noise SD 0.37–0.69.
  - Across inside-K domains the noise SD falls with stories per week with log-log slope −0.32. Independent stories would give −0.5. Noise SD is 1.52 at 2 stories a week and 0.64 at more than 21.
  - The median gap between #1 and #2 is 0.53 log points (q10 0.11, q90 1.05).
- **D5. Count-noise null for H2 and H2b.** Same 20 compound-Poisson worlds as H3's registered null, same code path.

  | | data | null (q05–q95) |
  |---|---|---|
  | weekly-increment tail, h = 1 … 52 | 1.43 … 1.30 | 1.25–1.29 at every lag |
  | block-mean tail, lags 1–4 | 1.17, 1.16, 1.25, 1.27 | 1.11–1.35 |
  | one-week increment variance | 3.45 | 3.50 |
  | 52-week increment variance | 3.77 | 3.63 |

  - The data's weekly tails exceed the null's q95 at every lag by 0.04–0.14.
  - The data's block-mean tails lie inside the null.

## 7. What this means (proposals; the owner decides claim language)

1. **The selection-optimism objection is now measured, not hypothetical.** On untouched data P4's margins over the augmented rivals are small and reversed. Defensible claim: the shared two-timescale layer delivers calibrated, well-scored forecasts and transports. Not defensible: the particular lasting-dynamics specification beats simpler lasting specifications. The latter should leave the abstract.
2. **Generality is graded by the lasting-to-passing variance ratio.** Facts that come from the passing layer and the boundary geometry transport:
   - exits as overtaking;
   - calibrated intervals;
   - jumps helping the head;
   - the sign of the decline asymmetry;
   - a temperament well above its null.

   Facts about lumpy lasting change and the size of temperament are platform-specific. A paper sentence could state this ratio per platform (D2) and claim the lasting-dynamics findings only where the ratio is large.
3. **A candidate mechanism, not adopted:** noise that falls with an entity's item volume, rather than with rank alone. It is the direct remedy for the leader failure (coll1) and connects to the production split (X2). It would need its own development dossier and a recovery check on the four development panels. Hacker News can no longer confirm it.
4. **The 9-scalar model is at least as good as the 12-scalar one off-sample.** H8 fails as an equivalence test because P4 is better by 2.3%. This strengthens the case for P4 as the paper's primary model; the owner decides.
