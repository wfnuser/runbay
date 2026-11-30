"""Shared Linux process-group, procfs memory, and provenance helpers for beta-bench Python runners."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time


def dump(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def process_stat(pid):
    tail = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return {
        "pid": pid,
        "state": tail[0],
        "pgid": int(tail[2]),
        "start_ticks": int(tail[19]),
    }


def group_members(groups):
    members = []
    for path in Path("/proc").iterdir():
        if not path.name.isdigit():
            continue
        try:
            if path.stat().st_uid != os.getuid():
                continue
            info = process_stat(int(path.name))
            if info["pgid"] in groups and info["state"] != "Z":
                members.append(info)
        except (FileNotFoundError, ProcessLookupError):
            continue
    return members


def parse_rollup(text):
    fields = {
        line.split()[0].rstrip(":"): int(line.split()[1])
        for line in text.splitlines()
        if line.startswith(("Rss:", "Pss:", "Swap:"))
    }
    # Missing PSS is an invalid measurement, never zero memory.
    return {
        "rss_kib": fields["Rss"],
        "pss_kib": fields["Pss"],
        "swap_kib": fields["Swap"],
    }


async def stop_group(process, grace=0.3):
    """Signal the group even when its leader exited before its descendants."""
    pgid = process.pid  # Every owned process is launched with start_new_session=True.
    live = group_members({pgid})
    for sig in (signal.SIGTERM, signal.SIGKILL):
        if not live:
            break  # Never escalate after observing the original group disappear.
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            break
        deadline = time.monotonic() + grace
        live = group_members({pgid})
        while live and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
            live = group_members({pgid})
    await asyncio.wait_for(process.wait(), 2)
    live = [p["pid"] for p in group_members({pgid})]
    return {
        "pid": pgid,
        "returncode": process.returncode,
        "live_group_pids": live,
        "passed": not live,
    }


async def finish_cleanup(coroutine):
    """Defer caller cancellation until the owned cleanup task has finished."""
    task = asyncio.create_task(coroutine)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


def script_provenance(script):
    try:
        commit = subprocess.check_output(
            ["git", "-C", str(script.parent), "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = None  # Source archives need not have Git metadata.
    return {
        "benchmark_sha256": hashlib.sha256(script.read_bytes()).hexdigest(),
        "runbay_commit": commit,
    }
