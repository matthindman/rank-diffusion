#!/bin/bash
# From the repository root, on the recorded branch, using the registered local inputs.
set -eu
export PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 VECLIB_MAXIMUM_THREADS=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
export RANKDIFF_HEAVY_SLOTS=1
unset R12_CACHE
py=/Library/Frameworks/Python.framework/Versions/3.11/bin/python3
out=llm_fitting/runs/2026-12-19_astra_push
test -d /Volumes/T9 || { echo 'T9 required'; exit 1; }
test -f "$out/REPRODUCE.md"
mkdir -p "$out/.scratch"
for script in panel anchors paired quarter modes fate challenge model_check calendar_check time_direction rebalance equal_clock audit_sql verify figures
do
    echo "Running $script"
    caffeinate -dims "$py" -u scripts/heavy_lock.py -- "$py" -u "$out/$script.py" > "$out/.scratch/replay_$script.log" 2>&1 || {
        tail -20 "$out/.scratch/replay_$script.log"; exit 1;
    }
done
echo 'Development analyses complete'
