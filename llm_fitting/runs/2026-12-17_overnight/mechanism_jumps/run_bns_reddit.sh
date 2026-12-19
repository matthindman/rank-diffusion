#!/bin/zsh
# POST HOC: jump-robust decomposition with worlds on the two Reddit panels, through the heavy-job lock.
cd /Users/hindman/Documents/GitHub/rank-diffusion
PY=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3
D=llm_fitting/runs/2026-12-17_overnight/mechanism_jumps
export OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 RANKDIFF_HEAVY_SLOTS=4
for pn in reddit_submissions_long reddit_comments_ext; do
  (cd $D && caffeinate -dims $PY ../../../../scripts/heavy_lock.py -- $PY -W ignore -u bns_posthoc.py $pn --n 5 > log_bns_$pn.txt 2>&1)
done
