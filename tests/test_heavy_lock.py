"""Unit tests for scripts/heavy_lock.py (isolated temp locks; never touches /tmp/rankdiff-heavy.*)."""
from __future__ import annotations

import fcntl
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/heavy_lock.py"
sys.path.insert(0, str(ROOT / "scripts"))
import heavy_lock as hl  # noqa: E402


def test_auto_sizing_profiles():
    # Current Apple M5 Pro (18 cores, 64 GB) -> 6 slots, 3 threads/slot, 8.0 GB swap cap
    assert hl.default_slots(cores=18, ram_gb=64.0) == 6
    assert hl.default_threads_per_slot(slots=6, cores=18) == 3
    assert hl.default_max_swap_gb(ram_gb=64.0) == 8.0
    # Older 10-core / 16 GB laptop -> 2 slots, 5 threads/slot, 2.4 GB swap cap
    assert hl.default_slots(cores=10, ram_gb=16.0) == 2
    assert hl.default_threads_per_slot(slots=2, cores=10) == 5
    assert hl.default_max_swap_gb(ram_gb=16.0) == 2.4
    # Very large host capped at 8 slots; tiny host floored at 1 slot
    assert hl.default_slots(cores=64, ram_gb=256.0) == 8
    assert hl.default_slots(cores=2, ram_gb=4.0) == 1


def test_build_child_env_respects_explicit_caller_threads():
    env = hl.build_child_env({"PATH": "/usr/bin", "OMP_NUM_THREADS": "7"}, threads=3, slot_idx=2, slots=6)
    assert env["OMP_NUM_THREADS"] == "7"
    assert env["OPENBLAS_NUM_THREADS"] == "3"
    assert env["VECLIB_MAXIMUM_THREADS"] == "3"
    assert env["RANKDIFF_HEAVY_SLOT_INDEX"] == "2"
    assert env["RANKDIFF_HEAVY_SLOTS_EFFECTIVE"] == "6"


def test_wire_compatible_flock_mutual_exclusion_and_timeout(tmp_path: Path):
    base = str(tmp_path / "lock")
    # Simulate an already-running legacy heavy_lock holding slot 0 with flock
    fh0 = open(f"{base}.0", "a+", encoding="utf-8")
    fcntl.flock(fh0, fcntl.LOCK_EX | fcntl.LOCK_NB)
    fh0.write("pid 99999 since 2026-12-19 13:00:00 in /tmp :: legacy_job\n")
    fh0.flush()
    try:
        # With slots=1, a new heavy_lock must NOT steal slot 0 and must time out cleanly (124)
        env = dict(os.environ, RANKDIFF_HEAVY_LOCK=base, RANKDIFF_HEAVY_SLOTS="1", RANKDIFF_HEAVY_POLL="0.1", RANKDIFF_HEAVY_MAX_SWAP_GB="0", RANKDIFF_HEAVY_NICE="0")
        p = subprocess.run(
            [sys.executable, str(SCRIPT), "--timeout", "0.35", "--", sys.executable, "-c", "print('should_not_run')"],
            env=env,
            capture_output=True,
            text=True,
        )
        assert p.returncode == 124
        assert "should_not_run" not in p.stdout
        assert "legacy_job" in p.stderr

        # With slots=2, it cleanly acquires slot 1 without disturbing slot 0
        env2 = dict(env, RANKDIFF_HEAVY_SLOTS="2")
        p2 = subprocess.run(
            [sys.executable, str(SCRIPT), "--", sys.executable, "-c", "import os; print(os.environ['RANKDIFF_HEAVY_SLOT_INDEX'])"],
            env=env2,
            capture_output=True,
            text=True,
        )
        assert p2.returncode == 0
        assert p2.stdout.strip() == "1"
        # Slot 0 metadata untouched
        fh0.seek(0)
        assert "legacy_job" in fh0.read()
    finally:
        fcntl.flock(fh0, fcntl.LOCK_UN)
        fh0.close()


def test_sigterm_kills_child_process_group_before_releasing_lock(tmp_path: Path):
    base = str(tmp_path / "siglock")
    pidfile = tmp_path / "child.pid"
    child_code = (
        f"import os, time; open({str(pidfile)!r}, 'w').write(str(os.getpid())); time.sleep(30)"
    )
    env = dict(
        os.environ,
        RANKDIFF_HEAVY_LOCK=base,
        RANKDIFF_HEAVY_SLOTS="1",
        RANKDIFF_HEAVY_MAX_SWAP_GB="0",
        RANKDIFF_HEAVY_NICE="0",
    )
    proc = subprocess.Popen([sys.executable, str(SCRIPT), "--", sys.executable, "-c", child_code], env=env)
    deadline = time.monotonic() + 5.0
    while not pidfile.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert pidfile.exists(), "child did not start"
    child_pid = int(pidfile.read_text().strip())

    # Send SIGTERM to heavy_lock; it must terminate child before exiting & freeing slot
    proc.send_signal(signal.SIGTERM)
    rc = proc.wait(timeout=8.0)
    assert rc == 128 + signal.SIGTERM

    # Child process must already be gone (no runaway orphan!)
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)

    # Slot 0 must be free and metadata cleared
    is_held, _ = hl.probe_slot(f"{base}.0")
    assert not is_held


def test_swap_backpressure_never_deadlocks_single_job(tmp_path: Path):
    base = str(tmp_path / "swaplock")
    # Even when swap is above limit, 0 held slots -> allows 1 job through (no deadlock)
    rc = hl.run_with_lock(
        [sys.executable, "-c", "pass"],
        slots=2,
        threads=2,
        lock_base=base,
        max_swap_gb=1.0,
        poll_cap=0.1,
        timeout=0.5,
        nice_inc=0,
        swap_probe=lambda: 99.0,
    )
    assert rc == 0

    # When 1 slot IS already held and swap is above limit -> pauses until timeout
    fh0 = open(f"{base}.0", "a+", encoding="utf-8")
    fcntl.flock(fh0, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        rc2 = hl.run_with_lock(
            [sys.executable, "-c", "pass"],
            slots=2,
            threads=2,
            lock_base=base,
            max_swap_gb=1.0,
            poll_cap=0.1,
            timeout=0.3,
            nice_inc=0,
            swap_probe=lambda: 99.0,
        )
        assert rc2 == 124
    finally:
        fcntl.flock(fh0, fcntl.LOCK_UN)
        fh0.close()


def test_status_flag_non_invasive(tmp_path: Path):
    base = str(tmp_path / "statlock")
    fh0 = open(f"{base}.0", "a+", encoding="utf-8")
    fcntl.flock(fh0, fcntl.LOCK_EX | fcntl.LOCK_NB)
    fh0.write("pid 12345 since 2026-12-19 13:00:00 :: test_holder\n")
    fh0.flush()
    try:
        env = dict(os.environ, RANKDIFF_HEAVY_LOCK=base, RANKDIFF_HEAVY_SLOTS="3")
        p = subprocess.run([sys.executable, str(SCRIPT), "--status"], env=env, capture_output=True, text=True)
        assert p.returncode == 0
        assert "slot 0: HELD" in p.stdout
        assert "test_holder" in p.stdout
        assert "slot 1: free" in p.stdout
        assert "Active heavy jobs: 1/3" in p.stdout
    finally:
        fcntl.flock(fh0, fcntl.LOCK_UN)
        fh0.close()
