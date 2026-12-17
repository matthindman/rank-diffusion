## 1. Should every rival run both ways?

Not across the board. Reviewers will raise two different objections:

- **"You beat strawmen."** Giving rivals our layer answers this.
- **"Your contribution is the layer, and you gave it away."** You answer this by measuring the layer's own effect once, openly, on a single backbone.

Running every rival both ways doubles the table without answering either objection better. Use the layer as a factor only where it settles something. You already have half of that measurement: `R0` vs `R1` is Gibrat without and with the layer. The trouble is that `R0` is calibrated to the 1-week change, which is the bad choice, so on its own it looks like a strawman.

## 2. The four possible additions

- **1-state diffusion calibrated to lasting σ_L: keep, main text.** This is the most valuable addition. Next to `R0`, it turns a strawman into a dilemma. Calibrate one state to the week and you over-disperse the year (`R0`: +84.7% X-CRPS, head share ≈ 1.0). Calibrate it to the year and it should miss short-run churn and 1-week coverage. That is direct evidence for two timescales. Write down the failure you expect before running it.
- **`R5` (Wright–Fisher neutral copying) with our layer: keep; SI, plus one sentence in the main text.** Neutral copying is the standard null model for attention, and referees will push on it. Right now the report says `R5`'s departure deficit, its inverted head-vs-body turnover gradient and its 1-week coverage depend on the missing layer. Running it removes that caveat. If `R5` still fails, the rejection is solid; if it improves, you've found out honestly.
- **`R3_native`: SI only, σ_L calibration only.** This is the firm-growth model as published. One row is enough to show the layer's gain isn't specific to Gibrat.
- **`R4_native`: skip.** Native Atlas is the 1-state Gibrat model plus rank-based drift. It adds a row but no new question.

## 3. How to structure the section

Each table answers one question:

- **Table 1, "Why two timescales?"** One backbone (Gibrat) at three settings: 1-state with 1-week σ, 1-state with lasting σ_L, and two-timescale. This is where the paper claims its central contribution, and it is measured on its own.
- **Table 2, "Given two timescales, which mechanism?"** Every rival that can take the layer gets it, and it is labelled as ours, with its effect pointing back to Table 1: `R1`, `R2`, `R3`, `R4` and `R5`+layer against `P4` and `M0`. `R6` is a rank-only model and can't take a layer that works on activity levels, so it stays native, with a note.
- **SI:** the native versions, all strata, and the audit trail.

State the rule once: each rival appears at its strongest fair form, and the layer appears once, as an ablation.

Be honest in the text about where the gains come from. The two-timescale split should account for most of the gap to the literature. `P4`'s extra mechanisms add a small but consistent increment: +2.9% to +4.2% mean CRPS over `R1`/`R3`/`R4`, and a win at every horizon and panel against `R1`, `R2` and `R4`. Concede two things: `R3` beats `P4` in some Reddit Comments 52-week cells, and Goal 1 band counts don't separate `P4` from `R1`/`R3`/`R4`. That gives the paper one big idea plus a modest refinement, which holds up better at PNAS than an oversold mechanism story.

The new arms are experiments on DEVELOPMENT data only, so they need no permission. Changing the paper's claim language does need your sign-off.
