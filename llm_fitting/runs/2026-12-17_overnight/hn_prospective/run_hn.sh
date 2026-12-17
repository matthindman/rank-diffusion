#!/usr/bin/env bash
# The single registered Hacker News run: intake (fail-closed), then E2-E5 and scoring.
# Prints counts until the intake gate passes; the runner then writes hn_results.json.
set -u
REPO=/Users/hindman/Documents/GitHub/rank-diffusion
PY=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3
HN=$REPO/llm_fitting/runs/2026-12-17_overnight/hn_prospective
RAW=$REPO/data/raw/hn_algolia_2018-12_2022-12
PANEL=$REPO/data/raw/hn_derived_2018-12_2022-12
OUT=$HN/out
mkdir -p "$PANEL" "$OUT"
cd "$HN" || exit 2
echo "== intake $(date)"
"$PY" -u hn_build_panel.py "$RAW" "$PANEL" > "$OUT/intake.log" 2>&1
st=$?
cp "$PANEL/intake_report.json" "$OUT/intake_report.json" 2>/dev/null
cat "$OUT/intake.log"
if [ $st -ne 0 ]; then echo "INTAKE FAILED (exit $st): test not run"; exit 3; fi
echo "== runner $(date)"
OMP_NUM_THREADS=4 RANKDIFF_HEAVY_SLOTS=4 "$PY" "$REPO/scripts/heavy_lock.py" -- \
  "$PY" -u hn_runner.py "$PANEL" "$OUT" > "$OUT/runner.log" 2>&1
echo "runner exit $? $(date)"
