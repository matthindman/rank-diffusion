# Goal 2 (fork B): rare lasting jumps, or persistent differences between outlets?

- **Who and when.**
  - Fork B, a Claude Opus 5.5 subagent of the overnight session, ran this work on 2026-12-17, about 20:40–21:57 JST.
  - It stopped at its turn limit before writing a report.
  - The main session wrote this report on 2026-12-18, at the owner's request ("write up the fork b results … do not redo them").
- **Sources.** Every number below is quoted from the fork's saved outputs: `tables.md`, `decompose.md`, `tables_posthoc.md`, `tables_clustering.md`, `tables_selection_lumpy.md`, `tables_shape.md`, `goal2_summary.json`, `s5_fresh_data.txt` and `s5_boot_data.json`.
- **Not rerun or reviewed.** Nothing was rerun, and the fork's code has not been reviewed line by line.
- **Data and evidence tier.** Development data only: `facebook_a`, `instagram_hm` (§2z-c apparatus), `reddit_comments_ext` and `reddit_submissions_long`. The work is an exploratory development measurement.
- **What was declared in advance.**
  - The predictions and the decision rule are in `PREDICTIONS.md`. It was last modified at 20:47; the first result file is at 20:55. The file's own text gives 20:50–21:10, which its modification time contradicts.
  - That file is uncommitted, so "written before any run" rests on file times and the fork's own statement. It is the fork's declaration, not an owner-approved protocol.
  - Everything marked POST HOC was designed after the declared results had been seen, and each script says so in its docstring.

## 1. Question and design

- **The objection.** Finding 1 says lasting movement is lumpy: the pooled ratio Var/(IQR/1.349)² of h-week increments stays at 1.6–2.3 out to a year. Fable 5.2 objected that a pooled ratio cannot tell rare jumps (J) from persistent differences in lasting volatility between outlets (H).
- **Worlds.** All were built through one code path, from P4 (`P4_m3_9sc`) fitted on each full panel:

  | world | what it is |
  |---|---|
  | P4 | as fitted: jumps at 2%/week |
  | J\* | the same jump variance in rarer, larger jumps; λ calibrated |
  | W0 | jump variance folded into smooth diffusion |
  | H\* | W0 plus a persistent lognormal multiplier on each outlet's lasting volatility; spread s_L calibrated |
  | A3 | the recorded no-jump ablation |

- **Calibration.** J\* and H\* were each matched to the data's mean log pooled ratio over h = 13–52.
- **Primary statistics.** All are on inside-K permanent-rank bands with presence ≥ 0.5, using band-week-demeaned increments:
  - **S1**: tail weight of increments standardized by each outlet's own leave-out scale (within-outlet lumpiness).
  - **S2**: time concentration of each outlet's squared moves. It is scale-free, so between-outlet differences cannot move it.
  - **S3**: split-half correlation of log movement size.
  - **S0**: slope of the pooled ratio from h = 13 to h = 52.
- **Decision rule.**
  - Position π = (data − H\*)/(J\* − H\*), with a power requirement.
  - A panel is **jumps** if at least 2 of S1–S3 are J-like and none is H-like.
- **Seeds.** 20 for evaluation, 4 for calibration and 5 for identification.

## 2. Results on the fork's declared rule (written before its first result; not an owner-registered protocol)

**Verdict on the fork's own decision rule: jumps on Facebook, Comments and Submissions.** Instagram, reported beside them, is jumps too.

| panel | S1(13) π | S2(13) π | S3(13) π | S0 π | verdict |
|---|---|---|---|---|---|
| Facebook | 1.27 J-like | 1.53 J-like | 0.27 between | 1.85 J-like | jumps |
| Comments | 2.41 J-like | 1.26 J-like | 0.94 J-like | 1.88 J-like | jumps |
| Submissions | 5.52 J-like | 1.40 J-like | 0.92 J-like | 2.25 J-like | jumps |
| Instagram (S3 at h = 4) | 2.14 J-like | 1.89 J-like | 5.59 J-like | no power | jumps |

A value of π above 1 means the data lie beyond J\*: no world tried is as lumpy as the data.

| statistic | panel | data | P4 | J\* | H\* | W0 |
|---|---|---:|---:|---:|---:|---:|
| pooled ratio at 52 weeks (Instagram 26) | Facebook | 1.58 | 1.16 | 1.57 | 1.95 | 1.11 |
| | Comments | 1.98 | 1.18 | 1.52 | 1.90 | 1.13 |
| | Submissions | 2.34 | 1.17 | 1.54 | 2.42 | 1.11 |
| | Instagram | 1.71 | 1.40 | 1.55 | 1.51 | 1.37 |
| within-outlet tail weight S1(13) | Facebook | 1.60 | 1.24 | 1.51 | 1.16 | 1.16 |
| | Comments | 1.58 | 1.12 | 1.28 | 1.06 | 1.06 |
| | Submissions | 2.84 | 1.16 | 1.41 | 1.09 | 1.08 |
| | Instagram | 1.73 | 1.35 | 1.51 | 1.32 | 1.32 |
| shape S0 (rise of the ratio from 13 to 52 weeks) | Facebook | −0.18 | −0.14 | +0.01 | +0.24 | −0.14 |
| | Comments | −0.13 | −0.10 | +0.03 | +0.22 | −0.10 |
| | Submissions | −0.42 | −0.14 | −0.02 | +0.31 | −0.12 |

- The data's ratio falls with horizon. Persistent heterogeneity makes it rise, because the lasting share of an increment grows with h.
- **Calibration hit the grid ends.**
  - J\* reached its smallest rate (0.00125/week) on all four panels. A post hoc extension down to 1/6400 per week still did not reach the target.
  - H\* reached the target on Facebook only (s_L = 2.23). On the other three it hit s_L = 3, and still did not reach the target when extended to 5.

### Identification: the estimator cannot recover the model's own jumps

`estimate_common` (meta default) was run on 5 simulated panels per world. Each cell gives the median jump-gap share and the number of seeds with jumps switched on.

| panel | data | P4 world (planted share) | J\* | W0 | H\* | SV (post hoc) |
|---|---|---|---|---|---|---|
| Facebook | 0.47 | 0.10, 0/5 (0.54) | 0.55, 5/5 | 0.15, 2/5 | 0.89, 5/5 | 0.94, 5/5 |
| Comments | 0.54 | 0.00, 0/5 (0.64) | 0.00, 0/5 | 0.00, 0/5 | 0.54, 5/5 | 0.26, 3/5 |
| Submissions | 0.39 | 0.01, 0/5 (0.51) | 0.14, 0/5 | 0.02, 0/5 | 0.90, 5/5 | 0.65, 5/5 |
| Instagram | 0.98 | 0.50, 4/5 (0.93) | 0.36, 4/5 | 0.26, 3/5 | 0.67, 5/5 | 0.54, 5/5 |

- On panels simulated from P4, where jumps carry 51–64% of lasting variance, the estimator measures almost no gap. On Facebook and both Reddit panels it switches the jumps off in every seed.
- Worlds with no jumps at all switch them on:
  - persistent between-outlet heterogeneity (H\*) on all four panels;
  - slowly varying volatility (SV) on all four, though in only 3 of 5 seeds on Comments.
- So the 51–64% of lasting variance that P4's fits assign to jumps is what the estimator reads from the data's excess tails. It is not a recovered jump share. By the program's rule 11 (a mechanism is established by recovery), the jump component is not established.

### Scores of the fork's predictions (its priors in parentheses)

| # | prediction | result | score |
|---|---|---|---|
| 1 | P0 reproduces the recorded Fig. 1C values within ±0.02 (95%) | 19 of 19 values | PASS |
| 2 | P4 under-reproduces the long-horizon ratio (75%) | 1.16–1.18 against 1.58–2.34; Instagram 1.40 against 1.71 | PASS |
| 3 | the jump gap is not specific to jumps: H\* gap share above 0.20 (70%) | 0.54–0.90, 4 of 4 | PASS |
| 4 | under-recovery in P4 worlds (70%) | 0.00–0.10 measured against 0.51–0.64 planted; Instagram 0.50 against 0.93 | PASS |
| 5 | persistent heterogeneity beyond the model's: S3(13) above P4's band on ≥ 2 of 3 (70%) | Facebook only | **FAIL** |
| 6 | within-outlet lumpiness beyond the smooth world W0 (60%) | 3 of 3 | PASS |
| 7 | H\* flatter than the data in shape (65%) | 3 of 3 | PASS |
| 8 | overall: mixed 45%, heterogeneity 35%, jumps 20% | jumps on 3 of 3, the outcome the fork rated least likely | scored as an outcome |
| 9 | H\* cannot reach the target somewhere (50%) | Comments, Submissions, Instagram | PASS |

## 3. POST HOC results (exploratory; designed after the declared results were seen)

### a. The tail weight is not an endpoint-spike artifact, and it is mostly within outlets

**Smoothing.** The data's longest-horizon ratio is almost unchanged when levels are replaced by 13-week means or a 5-week running median:

| panel | raw | 13-week means | 5-week running median |
|---|---:|---:|---:|
| Facebook | 1.58 | 1.54 | 1.62 |
| Instagram | 1.71 | 1.72 | 1.71 |
| Comments | 1.98 | 2.07 | 2.03 |
| Submissions | 2.34 | 2.10 | 2.22 |

**Within versus between outlets** (`decompose.py`). Log P0 was split into a within-outlet part (log S1) and the remainder. The within-outlet share of the data's excess over P4:

| panel | h = 4 | h = 13 | h = 26 |
|---|---:|---:|---:|
| Facebook | 1.10 | 0.75 | 0.51 |
| Comments | 0.68 | 0.63 | 0.71 |
| Submissions | 0.89 | 0.92 | 0.87 |
| Instagram | 1.21 | 1.12 | — |

### b. Big moves do not look like permanent jumps

1. **Sudden big moves mostly fade.** Fresh 4-week moves (|z| > 4, nothing above 2.5 in the 26 weeks before), median share of the move still held 52 weeks on:

   | panel | data, rises | data, falls | data, kept ≥ ½ | P4 | J\* |
   |---|---:|---:|---|---:|---:|
   | Facebook | 0.20 | −0.06 | 0.06–0.12 | — | — |
   | Comments | 0.26 | 0.19 | 0.26–0.33 | 0.59–0.62 | 0.73–0.84 |
   | Submissions | 0.18 | 0.08 | 0.21–0.29 | 0.50–0.59 | 0.61–0.68 |

   - The P4 and J\* columns give the range over both signs; Facebook had too few events in the worlds for a path. In P4, 0.51–0.60 of such events keep at least half the move.
   - The data have more of these moves than P4. Per 1,000 outlet-weeks, rises: Comments 0.215 against 0.125, Submissions 0.351 against 0.207, Facebook 0.110 against 0.013. Falls: 0.195 against 0.080, 0.263 against 0.127, 0.053 against 0.013.
2. **Big year-scale changes are not sudden** (`lumpy_year.py`). Take the top 5% of 52-week changes within each permanent-rank band (Instagram 24 weeks), cut into 4-week steps. The sudden share is the largest step in the direction of the change, divided by the change: 1 means the whole change came in one step, and a smooth run gives about 1/13. Median over moves, on the 5-week running median:

   | panel | data (rises / falls) | P4 | J\* | W0 |
   |---|---|---|---|---|
   | Facebook | 0.54 / 0.50 | 0.50 / 0.46 | 0.85 / 0.53 | 0.43 / 0.42 |
   | Comments | 0.47 / 0.44 | 0.46 / 0.43 | 0.72 / 0.48 | 0.40 / 0.40 |
   | Submissions | 0.41 / 0.37 | 0.44 / 0.40 | 0.80 / 0.44 | 0.37 / 0.36 |
   | Instagram | 0.68 / 0.65 | 0.59 / 0.59 | 0.72 / 0.58 | 0.58 / 0.59 |

   The data's big annual moves are about as gradual as P4's and far less sudden than rare-jump moves.
3. **Movement size clusters in time** (`clustering.py`). C is the correlation of an outlet's movement sizes (rank-normal scores within band and window) at the first lag with a gap of at least 12 weeks, minus the mean correlation at gaps of 39 weeks or more.

   | panel | h | data C (5–95%) | P4, J\*, W0, H\*, Hc, P4v | SV |
   |---|---|---|---|---|
   | Facebook | 4 | 0.024 (0.015, 0.035) | −0.007 to +0.005 | 0.011 |
   | Instagram | 4 | 0.020 (0.001, 0.043) | −0.007 to +0.005 | −0.004 |
   | Comments | 4 | 0.022 (0.019, 0.024) | −0.007 to +0.005 | 0.003 |
   | Comments | 13 | 0.021 (0.016, 0.025) | −0.007 to +0.005 | 0.007 |
   | Submissions | 4 | 0.032 (0.028, 0.036) | −0.007 to +0.005 | 0.008 |
   | Submissions | 13 | 0.032 (0.025, 0.039) | −0.007 to +0.005 | 0.015 |

   - Independent jumps and static heterogeneity give no clustering at all. Slowly varying volatility gives some.
   - Related: an outlet's weekly movement size in one half of the panel predicts the other half less well in the data than in any world. The split-half correlation at h = 1 (declared S3) is 0.46–0.63 in the data against 0.77–0.93 in the worlds.
4. **Big rises last; big falls largely recover.** Retention slope of big 13-week moves (|z| > 3) 52 weeks on (Instagram 13):

   | panel | data rises | data falls | P4 rises | P4 falls |
   |---|---:|---:|---:|---:|
   | Facebook | 0.84 | 0.40 | 0.76 | 0.56 |
   | Instagram | 0.88 | 0.26 | 0.70 | 0.63 |
   | Comments | 0.98 | 0.36 | 0.68 | 0.63 |
   | Submissions | 1.04 | 0.18 | 0.75 | 0.64 |

   - **Look-ahead check** (`selection_check.py`; moves from week 26 on Facebook, 13 on Instagram and 60 on Reddit, with L = 26, 13 and 52). A universe built only from weeks before the move keeps the gap (rises minus falls):
     - Facebook +0.19 (L = 26);
     - Instagram +0.56;
     - Comments +0.38 (against +0.64 with the whole-panel universe);
     - Submissions +0.71.
   - **Fresh moves only.** Rises 0.71–0.92; falls 0.08–0.43.
   - **Uncertainty.** Facebook's bootstrap 90% interval for the gap is (0.17, 0.63).
   - **Where it is strongest.** On Reddit the gap is largest at the bottom of the ladder. Falls retained, head → middle → bottom third: Comments 0.60, 0.41, 0.25; Submissions 0.52, 0.25, 0.08.
   - **Against the worlds.** P4 is nearly symmetric. The SV world, with symmetric shocks and slowly varying volatility, reproduces much of the Reddit gap with the whole-panel universe (Comments +0.67, Submissions +0.57). It does not reproduce it on Instagram, or with the look-ahead-free universe.
   - **Related record.** This bears on the Reddit decline asymmetry of §2z-dv (R20). It was not reconciled with it.
5. **Jump-robust decomposition** (`bns_posthoc.py`, realized against bipower variation). Share of weekly variance in moves beyond 4 local sigmas:

   | world | Facebook | Instagram | Comments | Submissions |
   |---|---:|---:|---:|---:|
   | data | 0.066 | 0.024 | 0.080 | 0.402 |
   | P4 | 0.005 | 0.000 | 0.008 | 0.024 |
   | J\* | 0.022 | 0.004 | 0.027 | 0.051 |
   | SV | 0.007 | 0.001 | 0.019 | 0.046 |

   - Weekly big moves in the data lean upward: Comments 0.051 up against 0.029 down.
   - Much of this weekly mass is probably passing, since item 1 shows sudden big moves mostly fade. The decomposition itself does not separate the layers.

### c. One volatility trait for all movement

- These worlds share one volatility trait across all movement:
  - **Hc**: W0 with lasting volatility scaled by the passing amplitude;
  - **P4c**: P4 with the model's γ_L = 1 option;
  - **P4v**: P4 with the core and the jumps both scaled.
- They reproduce 9–68% of the data's excess pooled ratio over W0 (P4v: Facebook 0.68, Instagram 0.31, Comments 0.31, Submissions 0.27). P4 itself reproduces 0.04–0.11.
- None raises the within-outlet S1(13) toward the data's, so they do not reproduce the lumpiness.

## 4. Reading (main session)

1. **Finding 1's measurement holds up.**
   - The ratio is reproduced.
   - It survives smoothing out one- and two-week spikes.
   - It is mostly within outlets.
   - It falls with horizon, which static heterogeneity between outlets cannot produce.

   Fable 5.2's alternative, persistent differences between outlets, is not the main source.
2. **The mechanism is not P4's rare permanent Gaussian jumps.**
   - P4 reproduces 4–11% of the data's excess pooled ratio over the smooth world W0.
   - Its own estimator does not recover its jumps.
   - The jump gap fires in worlds without jumps.
   - Sudden big moves in the data mostly fade within a year.
   - Big annual changes are built gradually.
   - Movement size clusters in time.
   - Big rises last while big falls recover.
3. **The closest world tried is slowly varying lasting volatility (SV),** and it is post hoc. It gives some clustering, the long-horizon ratio and part of the Reddit asymmetry. But its calibration hit the grid end on three panels, and it misses Instagram and the look-ahead-free asymmetry. No mechanism is established.
4. **Proposals for claim language** (the owner decides):
   - Finding 1 can say that lasting change is heavy-tailed within outlets and bursty in time.
   - It should not say that this is carried by rare oversized jumps.
   - The model's jump share should be described as a fitted split of lasting variance, not as a measured share of jumps.
   - Fable's objection is answered on the heterogeneity side. The jump reading is not established.

## 5. Caveats

- The code was not reviewed, and nothing was rerun.
- The fork imported the working-copy `common_rankdiff.py`, which carries another session's uncommitted `jump_dist` edit. That edit leaves the meta fits bit-identical (`../record_closure/jumpdist_identity.log`) and does not touch the simulator.
- **Seeds.** 20 for the declared evaluation, 3–5 for the post hoc worlds.
- **Instagram** runs through the §2z-c apparatus with T = 52, and is reported beside the verdict panels.
- **Grid ends.** J\*, H\* and SV calibrations hit their grid ends on most panels, so those worlds sit at the end of their grids, not at the target.
- **Concurrency.** Heavy runs went through `scripts/heavy_lock.py` with its slot count raised to 4 (`run_all.sh` starts the panels at once), beside the other forks' jobs. This departs from the owner's rule of one heavy job at a time (MODEL_STATUS §2z-ee §3).

## 6. Files

All files are in `mechanism_jumps/`.

| what | files |
|---|---|
| declared design | `PREDICTIONS.md` |
| declared-design code | `mech_lib.py`, `run_panel.py`, `run_all.sh`, `aggregate.py` |
| declared results | `results_<panel>.json`, `summary.json`, `tables.md`, `log_<panel>.txt` |
| post hoc: posthoc | `mech_posthoc.py` / `run_posthoc.py` → `posthoc_<panel>.json`, `tables_posthoc.md` |
| post hoc: decomposition | `decompose.py` → `decompose.md` |
| post hoc: clustering | `clustering.py` → `clustering_<panel>.json`, `tables_clustering.md` |
| post hoc: selection and lumpy year | `selection_check.py`, `lumpy_year.py` → `tables_selection_lumpy.md` |
| post hoc: shape | `shape_posthoc.py`, `shape_worlds.py`, `sv_shape.py`, `sv_thirds.py`, `bns_posthoc.py`, `s5_boot.py`, `s5_fresh.py` → `tables_shape.md` |
| summary and figures | `make_goal2_summary.py` → `goal2_summary.json`; `make_figure.py`, `make_figure_shape.py` → `fig_goal2_mechanism.{pdf,png}`, `fig_goal2_shape.{pdf,png}` (internal diagnostics) |
