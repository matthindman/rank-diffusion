# Research Council — Stage 1: Independent Blind Ideation

You are an independent member of a two-model heterogeneous **Research Council** advising the `rank-diffusion` research program (a *PNAS*-track paper building a unified stochastic model of rank dynamics in digital attention).

## Ground Rules (Strict)
1. **Read-only & strictly DEVELOPMENT data:** Do NOT edit any files, do NOT run destructive commands, and do NOT open, read, or inspect any SEALED or EXPOSURE-UNKNOWN datasets (`llm_fitting/SEALED_PATHS.json` — Reddit 2023–24 bridge, Wikipedia, YouTube).
2. **Strict Phase Isolation:** Do NOT read any other files inside `llm_fitting/runs/2026-11-25_common_model/research_council_2026-11-27/`. This Stage 1 memo must be 100% your own independent thinking so the council benefits from genuine orthogonal diversity.
3. **Required Reading (read in full first):**
   - `llm_fitting/SYNTHESIS_ROUNDS_1_TO_9_2026-11-27.md` (the revised briefing packet — pay close attention to §1.1, §2, §5, §6 Dead-End Registry, §7 Open Challenges including Challenge 7, and §8 Protocol)
   - `llm_fitting/SUBSTANTIVE_INSIGHTS_DIGITAL_ATTENTION_2026-11-27.md` (companion vetted stylized-fact dossier)
   - You may also inspect `llm_fitting/common_rankdiff.py`, `llm_fitting/MODEL_STATUS.md`, or archived DEVELOPMENT JSONs/reports inside `llm_fitting/runs/2026-11-25_common_model/` to verify mathematical details.
4. **Zero hallucination / zero hand-waving:** Anchor every number to the briefing packet or repo files you actually read. Mark any back-of-the-envelope calculation you do yourself as **[own arithmetic]**.

## Your Task (Write Your Stage 1 Independent Memo to stdout in Markdown)

Keep the memo sharp, concrete, and publication-focused (~2,000–3,200 words). Structure it into exactly four sections:

### Section 1: Strategic Diagnosis Through a PNAS Lens
- What is the **single highest-leverage gap** between the current Round 6 champion (`Common-S2` / `Common-S3`) and a landmark *PNAS*-level model that simultaneously predicts well, formalizes the best current theories of digital attention, and gives future researchers a clean, extensible framework?
- Where has hyper-focusing on the integer count of estimated scalars (`11` vs `12` vs `14`) actually **hurt** conceptual simplicity, identifiability, or theoretical coherence (e.g., awkward fixed conventions or the `S2`/`S3` fork)?

### Section 2: Your Top 3–4 Concrete Proposals (Strict Phase A Schema)
Propose **3 to 4 concrete, distinct, testable modeling/estimation/filtering ideas**.
- **At least one proposal MUST directly engage Challenge 7:** What would you do if granted **2–3 additional theoretically motivated parameters** (or allowed to replace current ad-hoc conventions with cleaner identifiable parameters) to deliver *both* better predictions AND a more theoretically coherent, hypothesis-testing model?
- **At least one proposal** should target a **0-generative-scalar estimator or inference/filtering upgrade** (or a clean structural unification) if you judge one has high expected return.
- For **every proposal**, use all 6 fields:
  1. **Target Challenge(s) & Publication Payoff** (both predictive and theoretical/hypothesis-testing payoff)
  2. **Core Mathematical Idea** (exact equations; clearly separate generative vs. estimator vs. filter changes)
  3. **Conceptual Simplicity & Identification Accounting** (scalar delta `+0/+1/+2/+3`, net conceptual complexity delta, exact closed-form or declared moment identifying every parameter, exact zero-out condition)
  4. **Anti-Duplication Check Against Section 6** (which dead end(s) it resembles and mathematically why it avoids that exact failure mode)
  5. **Falsifiable Pre-Run Predictions & Hypothesis Tests** (explicit expected gains AND honest downside risks across `Gate v1`, `Goal 1`, `Goal 2`, planted recovery, and substantive hypotheses)
  6. **Minimal Cheapest Diagnostic First** (a concrete `<2-minute` falsifying diagnostic on the 4 DEVELOPMENT caches before running the full Gate + Gold harness)

### Section 3: Pre-Mortem & Stop-Rule (What NOT to Chase, and When to Unseal)
- Name 2–3 tempting directions on DEVELOPMENT data that you would **explicitly advise against chasing** (overfitting risk, non-identifiability on `T = 52–213` weeks, or low PNAS payoff).
- State a concrete, objective **stop-and-unseal rule**: what exact milestones should trigger freezing the held-out protocol and opening the sealed datasets (`Reddit 2023–24`, `Wikipedia`, `YouTube`) rather than running endless development rounds?

### Section 4: Provisional Priority Ranking (1 to N)
A compact table ranking your proposals by expected **PNAS scientific + predictive ROI**, listing: Rank, Proposal Name, Type (Generative / Estimator / Filter / Hybrid), Scalar Delta & Conceptual Effect, Cheapest Kill-Test, and Estimated Implementation Effort (`Low / Medium / High`).
