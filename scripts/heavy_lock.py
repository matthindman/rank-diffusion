#!/usr/bin/env python3
"""Run heavy jobs with cross-agent concurrency, thread, and swap guardrails.

    python scripts/heavy_lock.py [options] -- <command> [args...]
    python scripts/heavy_lock.py --status

Multiple agents and working copies share one machine. This wrapper acquires an
operating-system advisory file lock (`fcntl.flock`) on `/tmp/rankdiff-heavy.N`,
runs the command in its own process group with a balanced BLAS/OpenMP thread
budget, and holds the lock until the child process group has completely exited.

Wire-compatible with earlier `heavy_lock.py` processes: lock files remain
`/tmp/rankdiff-heavy.0`, `.1`, ... using `fcntl.flock(LOCK_EX | LOCK_NB)` and
are never unlinked, so revising this script does not disturb already-running
jobs holding slots.

Defaults (auto-sized from detected CPU cores and RAM; override via env/flags):
  - Slots (`RANKDIFF_HEAVY_SLOTS` / `--slots`):
      max(1, min(8, cores // 3, int(ram_gb // 8)))
      -> 6 on an 18-core / 64 GB Apple M5 Pro, 2 on a 10-core / 16 GB machine.
  - Thread budget per slot (`RANKDIFF_HEAVY_THREADS` / `--threads`):
      max(1, cores // slots) -> 3 threads/slot on 18 cores / 6 slots.
      Applied via setdefault to OMP_NUM_THREADS, OPENBLAS_NUM_THREADS,
      MKL_NUM_THREADS, VECLIB_MAXIMUM_THREADS, NUMEXPR_NUM_THREADS so any
      explicit caller setting is respected.
  - Swap backpressure (`RANKDIFF_HEAVY_MAX_SWAP_GB`):
      min(8.0, max(2.0, 0.15 * ram_gb)) GB (8.0 GB on 64 GB RAM; 0 disables).
      Pauses new launches only while at least one other slot is already held,
      so a single job can never deadlock.
  - Nice increment (`RANKDIFF_HEAVY_NICE`, default 5; 0 disables):
      Mild background priority keeps interactive sessions responsive.
  - Lock base (`RANKDIFF_HEAVY_LOCK`, default `/tmp/rankdiff-heavy`).
  - Poll interval cap (`RANKDIFF_HEAVY_POLL`, default 5.0 s, jittered backoff).
  - Optional wait timeout (`RANKDIFF_HEAVY_TIMEOUT` / `--timeout`, seconds).
"""
from __future__ import annotations

import fcntl
import glob
import os
import random
import re
import signal
import subprocess
import sys
import time
from typing import Callable

THREAD_ENV_VARS = (
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "NUMEXPR_NUM_THREADS",
)


def detect_cpu_count() -> int:
    return max(1, os.cpu_count() or 4)


def detect_ram_gb() -> float:
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if pages > 0 and page_size > 0:
            return (pages * page_size) / (1024.0 ** 3)
    except (AttributeError, OSError, ValueError):
        pass
    return 16.0


def default_slots(cores: int | None = None, ram_gb: float | None = None) -> int:
    c = detect_cpu_count() if cores is None else max(1, int(cores))
    r = detect_ram_gb() if ram_gb is None else max(1.0, float(ram_gb))
    return max(1, min(8, c // 3, int(r // 8)))


def default_threads_per_slot(slots: int, cores: int | None = None) -> int:
    c = detect_cpu_count() if cores is None else max(1, int(cores))
    return max(1, c // max(1, int(slots)))


def default_max_swap_gb(ram_gb: float | None = None) -> float:
    r = detect_ram_gb() if ram_gb is None else max(1.0, float(ram_gb))
    return round(min(8.0, max(2.0, 0.15 * r)), 2)


def _parse_size_to_gb(val: float, unit: str) -> float:
    u = unit.upper()
    if u.startswith("G"):
        return val
    if u.startswith("M"):
        return val / 1024.0
    if u.startswith("K"):
        return val / (1024.0 ** 2)
    return val / (1024.0 ** 3)


def detect_swap_used_gb() -> float | None:
    """Best-effort live swap usage in GB (stdlib only; returns None if unavailable)."""
    if sys.platform == "darwin":
        try:
            out = subprocess.check_output(
                ["sysctl", "-n", "vm.swapusage"],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=2.0,
            )
            m = re.search(r"used\s*=\s*([0-9.]+)\s*([KMGTP]?B?)", out, re.IGNORECASE)
            if m:
                return _parse_size_to_gb(float(m.group(1)), m.group(2) or "M")
        except Exception:
            return None
        return None
    if sys.platform.startswith("linux"):
        try:
            total = free = None
            with open("/proc/meminfo", "r", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("SwapTotal:"):
                        total = float(line.split()[1])
                    elif line.startswith("SwapFree:"):
                        free = float(line.split()[1])
            if total is not None and free is not None:
                return max(0.0, (total - free) / (1024.0 ** 2))
        except Exception:
            return None
    return None


def probe_slot(path: str) -> tuple[bool, str]:
    """Non-invasively check whether a lock file is currently exclusively held.

    Uses LOCK_SH | LOCK_NB on read-only mode so it never creates, truncates, or
    blocks writers. Returns (is_held, metadata_text).
    """
    if not os.path.exists(path):
        return False, ""
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            try:
                fcntl.flock(fh, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                fh.seek(0)
                return True, fh.read().strip() or "held (no metadata)"
            else:
                fcntl.flock(fh, fcntl.LOCK_UN)
                return False, ""
    except OSError:
        return False, ""


def count_held_slots(base: str, slots: int) -> tuple[int, list[str]]:
    held = 0
    holders: list[str] = []
    for i in range(slots):
        is_held, info = probe_slot(f"{base}.{i}")
        if is_held:
            held += 1
            holders.append(f"[{i}] {info}")
    return held, holders


def print_status(base: str, slots: int, threads: int, max_swap_gb: float) -> int:
    cores = detect_cpu_count()
    ram = detect_ram_gb()
    swap = detect_swap_used_gb()
    swap_str = f"{swap:.2f} GB" if swap is not None else "unavailable"
    print(f"Machine: {cores} cores, {ram:.1f} GB RAM | Swap used: {swap_str} (limit: {max_swap_gb:.1f} GB)")
    print(f"Config:  slots={slots}, default_threads_per_slot={threads}, lock_base={base}")

    # Inspect both configured slots and any higher-numbered existing slot files.
    existing = set()
    for p in glob.glob(f"{base}.*"):
        suffix = p[len(base) + 1 :]
        if suffix.isdigit():
            existing.add(int(suffix))
    indices = sorted(set(range(slots)) | existing)
    active = 0
    for i in indices:
        path = f"{base}.{i}"
        is_held, info = probe_slot(path)
        tag = "HELD" if is_held else "free"
        if is_held:
            active += 1
        extra = f"  {info}" if is_held else ""
        beyond = " (above current slot cap)" if i >= slots else ""
        print(f"  slot {i}: {tag}{beyond}{extra}")
    print(f"Active heavy jobs: {active}/{slots}")
    return 0


def build_child_env(
    base_env: dict[str, str],
    threads: int,
    slot_idx: int,
    slots: int,
) -> dict[str, str]:
    env = dict(base_env)
    t_str = str(max(1, int(threads)))
    for var in THREAD_ENV_VARS:
        env.setdefault(var, t_str)
    env["RANKDIFF_HEAVY_SLOT_INDEX"] = str(slot_idx)
    env["RANKDIFF_HEAVY_SLOTS_EFFECTIVE"] = str(slots)
    return env


def _kill_process_group(pid: int, sig: int) -> None:
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass
    except PermissionError:
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            pass


def _parse_args(argv: list[str]) -> tuple[dict, list[str]]:
    opts: dict[str, object] = {
        "status": False,
        "slots": None,
        "threads": None,
        "timeout": None,
        "nice": None,
        "max_swap_gb": None,
        "lock_base": None,
    }
    i = 0
    n = len(argv)
    while i < n:
        arg = argv[i]
        if arg == "--":
            return opts, argv[i + 1 :]
        if arg in ("-h", "--help"):
            opts["help"] = True
            return opts, []
        if arg == "--status":
            opts["status"] = True
            i += 1
        elif arg == "--slots" and i + 1 < n:
            opts["slots"] = int(argv[i + 1])
            i += 2
        elif arg == "--threads" and i + 1 < n:
            opts["threads"] = int(argv[i + 1])
            i += 2
        elif arg == "--timeout" and i + 1 < n:
            opts["timeout"] = float(argv[i + 1])
            i += 2
        elif arg == "--nice" and i + 1 < n:
            opts["nice"] = int(argv[i + 1])
            i += 2
        elif arg == "--max-swap-gb" and i + 1 < n:
            opts["max_swap_gb"] = float(argv[i + 1])
            i += 2
        elif arg == "--lock-base" and i + 1 < n:
            opts["lock_base"] = argv[i + 1]
            i += 2
        else:
            # First unrecognized token starts the command (backward-compatible without `--`)
            return opts, argv[i:]
    return opts, []


def run_with_lock(
    cmd: list[str],
    *,
    slots: int,
    threads: int,
    lock_base: str,
    max_swap_gb: float,
    poll_cap: float = 5.0,
    timeout: float | None = None,
    nice_inc: int = 5,
    swap_probe: Callable[[], float | None] = detect_swap_used_gb,
) -> int:
    if slots < 1:
        raise ValueError(f"slots must be >= 1, got {slots}")

    if nice_inc > 0:
        try:
            os.nice(nice_inc)
        except OSError:
            pass

    handles = [open(f"{lock_base}.{i}", "a+", encoding="utf-8") for i in range(slots)]
    acquired_idx: int | None = None
    acquired_fh = None
    proc: subprocess.Popen | None = None
    received_sig: list[int] = []

    def _on_signal(signum: int, _frame) -> None:
        if not received_sig:
            received_sig.append(signum)
        if proc is not None and proc.poll() is None:
            _kill_process_group(proc.pid, signum)

    old_sigterm = signal.getsignal(signal.SIGTERM)
    old_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    told_slots = False
    told_swap = False
    t_start = time.monotonic()
    poll_s = min(1.0, max(0.1, poll_cap))

    try:
        while True:
            if received_sig:
                return 128 + received_sig[0]

            # Swap-pressure backpressure: pause if swap exceeds threshold AND at
            # least one other heavy job is currently running (never deadlocks).
            if max_swap_gb > 0.0:
                swap_now = swap_probe()
                if swap_now is not None and swap_now >= max_swap_gb:
                    held_now, holders = count_held_slots(lock_base, slots)
                    if held_now > 0:
                        if not told_swap:
                            print(
                                f"waiting: swap used {swap_now:.2f} GB >= limit {max_swap_gb:.2f} GB "
                                f"({held_now} active heavy job(s)):\n  " + "\n  ".join(holders),
                                file=sys.stderr,
                                flush=True,
                            )
                            told_swap = True
                        if timeout is not None and (time.monotonic() - t_start) >= timeout:
                            print("heavy_lock timeout while waiting for swap to drop", file=sys.stderr, flush=True)
                            return 124
                        time.sleep(poll_s * random.uniform(0.85, 1.15))
                        poll_s = min(poll_cap, poll_s * 1.5)
                        continue

            for idx, fh in enumerate(handles):
                try:
                    fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                acquired_idx = idx
                acquired_fh = fh
                break

            if acquired_fh is not None:
                break

            if not told_slots:
                holders = []
                for idx, fh in enumerate(handles):
                    fh.seek(0)
                    holders.append(f"[{idx}] {fh.read().strip() or 'unknown'}")
                print(
                    f"waiting for a heavy-job slot ({slots}/{slots} busy); held by:\n  "
                    + "\n  ".join(holders),
                    file=sys.stderr,
                    flush=True,
                )
                told_slots = True

            if timeout is not None and (time.monotonic() - t_start) >= timeout:
                print("heavy_lock timeout while waiting for a slot", file=sys.stderr, flush=True)
                return 124

            time.sleep(poll_s * random.uniform(0.85, 1.15))
            poll_s = min(poll_cap, poll_s * 1.5)

        # Close all non-acquired handles immediately so we only hold our own fd.
        for idx, fh in enumerate(handles):
            if idx != acquired_idx:
                fh.close()
        handles = [acquired_fh]

        env = build_child_env(os.environ, threads=threads, slot_idx=acquired_idx, slots=slots)
        proc = subprocess.Popen(cmd, env=env, start_new_session=True)

        acquired_fh.seek(0)
        acquired_fh.truncate()
        acquired_fh.write(
            f"pid {os.getpid()} child {proc.pid} threads {env['OMP_NUM_THREADS']} "
            f"since {time.strftime('%F %T')} in {os.getcwd()} :: {' '.join(cmd)}\n"
        )
        acquired_fh.flush()

        while True:
            try:
                rc = proc.wait(timeout=0.5)
                break
            except subprocess.TimeoutExpired:
                if received_sig:
                    _kill_process_group(proc.pid, received_sig[0])
                    try:
                        proc.wait(timeout=5.0)
                    except subprocess.TimeoutExpired:
                        _kill_process_group(proc.pid, signal.SIGKILL)
                        proc.wait()
                    return 128 + received_sig[0]

        if received_sig:
            return 128 + received_sig[0]
        return int(rc)
    finally:
        # Ensure child process group cannot outlive the lock on any exception.
        if proc is not None and proc.poll() is None:
            _kill_process_group(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                _kill_process_group(proc.pid, signal.SIGKILL)
                proc.wait()
        if acquired_fh is not None:
            try:
                acquired_fh.seek(0)
                acquired_fh.truncate()
                acquired_fh.flush()
            except OSError:
                pass
            try:
                fcntl.flock(acquired_fh, fcntl.LOCK_UN)
            except OSError:
                pass
        for fh in handles:
            try:
                fh.close()
            except OSError:
                pass
        signal.signal(signal.SIGTERM, old_sigterm)
        signal.signal(signal.SIGINT, old_sigint)


def main(argv: list[str] | None = None) -> int:
    opts, cmd = _parse_args(sys.argv[1:] if argv is None else argv)
    if opts.get("help"):
        print(__doc__)
        return 0

    ram = detect_ram_gb()
    cores = detect_cpu_count()
    slots = (
        int(opts["slots"])
        if opts["slots"] is not None
        else int(os.environ.get("RANKDIFF_HEAVY_SLOTS", str(default_slots(cores, ram))))
    )
    threads = (
        int(opts["threads"])
        if opts["threads"] is not None
        else int(os.environ.get("RANKDIFF_HEAVY_THREADS", str(default_threads_per_slot(slots, cores))))
    )
    max_swap_gb = (
        float(opts["max_swap_gb"])
        if opts["max_swap_gb"] is not None
        else float(os.environ.get("RANKDIFF_HEAVY_MAX_SWAP_GB", str(default_max_swap_gb(ram))))
    )
    lock_base = (
        str(opts["lock_base"])
        if opts["lock_base"] is not None
        else os.environ.get("RANKDIFF_HEAVY_LOCK", "/tmp/rankdiff-heavy")
    )
    poll_cap = float(os.environ.get("RANKDIFF_HEAVY_POLL", "5.0"))
    timeout_env = os.environ.get("RANKDIFF_HEAVY_TIMEOUT")
    timeout = (
        float(opts["timeout"])
        if opts["timeout"] is not None
        else (float(timeout_env) if timeout_env else None)
    )
    nice_inc = (
        int(opts["nice"])
        if opts["nice"] is not None
        else int(os.environ.get("RANKDIFF_HEAVY_NICE", "5"))
    )

    if opts["status"]:
        return print_status(lock_base, slots, threads, max_swap_gb)

    if not cmd:
        print(__doc__)
        return 2

    return run_with_lock(
        cmd,
        slots=slots,
        threads=threads,
        lock_base=lock_base,
        max_swap_gb=max_swap_gb,
        poll_cap=poll_cap,
        timeout=timeout,
        nice_inc=nice_inc,
    )


if __name__ == "__main__":
    sys.exit(main())
