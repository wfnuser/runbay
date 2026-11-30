#!/usr/bin/env python3
"""Reproducible git worktree branching benchmark matching storage_study.rs fixtures.

Usage:
    python3 -B scripts/bench/worktree_bench.py --filesystem APFS
    python3 -B scripts/bench/worktree_bench.py --filesystem ext4 --tmp-parent /tmp

Creates synthetic repositories of 8-byte little-endian files grouped into directories
of 256 (`d{i // 256}/f{i}`, identical to `crates/runbay-mvcc/examples/storage_study.rs`),
commits them once, and times `git worktree add --detach` for single-worker medians and
barrier-synchronized concurrent worker batches. Verifies write isolation and inode
distinctness, then removes all temporary files automatically.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import tempfile
import threading
import time


def run_git(repo: Path, *args: str) -> None:
    res = subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "core.filesRefLockTimeout=5000",
            "-c",
            "core.packedRefsTimeout=5000",
            *args,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    if res.returncode != 0:
        raise RuntimeError(
            f"git {' '.join(args)} failed (rc={res.returncode}): {res.stderr.strip()}"
        )


def git_version() -> str:
    return subprocess.check_output(["git", "--version"], text=True).strip()


def build_seed_repo(root: Path, n_files: int) -> Path:
    repo = root / f"repo_{n_files}"
    repo.mkdir()
    run_git(repo, "init", "-q")
    run_git(repo, "config", "user.name", "bench")
    run_git(repo, "config", "user.email", "bench@example.invalid")
    run_git(repo, "config", "commit.gpgsign", "false")
    for i in range(n_files):
        d = repo / f"d{i // 256}"
        if i % 256 == 0:
            d.mkdir()
        (d / f"f{i}").write_bytes(i.to_bytes(8, "little"))
    run_git(repo, "add", ".")
    run_git(repo, "commit", "-q", "-m", "seed")
    return repo


def measure_concurrent(
    repo: Path,
    wt_root: Path,
    n_files: int,
    workers: int,
    filesystem: str,
    git_ver: str,
    tag: str,
) -> dict:
    base_probe = repo / "d0" / "f0"
    base_ino = base_probe.stat().st_ino
    expected_bytes = (0).to_bytes(8, "little")

    barrier = threading.Barrier(workers)
    wt_paths = [wt_root / f"wt_{tag}_{i}" for i in range(workers)]
    retries_lock = threading.Lock()
    total_retries = [0]

    def worker_fn(idx: int) -> float:
        barrier.wait()
        t0 = time.perf_counter()
        last_err = None
        for attempt in range(8):
            try:
                run_git(repo, "worktree", "add", "--detach", "-q", str(wt_paths[idx]), "HEAD")
                return round((time.perf_counter() - t0) * 1000.0, 3)
            except RuntimeError as e:
                last_err = e
                msg = str(e)
                if "commondir" in msg or "already exists" in msg or "Unable to create" in msg:
                    with retries_lock:
                        total_retries[0] += 1
                    time.sleep(0.02 * (attempt + 1))
                    continue
                raise
        raise last_err

    t_wall0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(worker_fn, i) for i in range(workers)]
        latencies = sorted(f.result() for f in futs)
    wall_ms = round((time.perf_counter() - t_wall0) * 1000.0, 3)

    # Check inode sharing BEFORE any mutation.
    inodes = [p.joinpath("d0", "f0").stat().st_ino for p in wt_paths]
    unique_inodes = len(set(inodes))
    same_inode_as_base = any(ino == base_ino for ino in inodes)

    # Verify write isolation across all worktrees and base repo.
    for idx, p in enumerate(wt_paths):
        p.joinpath("d0", "f0").write_bytes(f"wt-{idx}".encode())
    isolated = base_probe.read_bytes() == expected_bytes and all(
        p.joinpath("d0", "f0").read_bytes() == f"wt-{idx}".encode()
        for idx, p in enumerate(wt_paths)
    )

    # Clean up worktrees so subsequent batches start clean.
    for p in wt_paths:
        run_git(repo, "worktree", "remove", "--force", str(p))

    return {
        "case": "worktree_fork",
        "files": n_files,
        "filesystem": filesystem,
        "method": "git_worktree_add_detach",
        "workers": workers,
        "wall_ms": wall_ms,
        "latencies_ms": latencies,
        "unique_inodes": unique_inodes,
        "same_inode_as_base": same_inode_as_base,
        "isolated": isolated,
        "git_race_retries": total_retries[0],
        "platform": f"{platform.system().lower()}-{platform.machine().lower()}",
        "git_version": git_ver,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--filesystem", default="APFS", help="Filesystem label (e.g. APFS, ext4)")
    ap.add_argument("--tmp-parent", type=Path, default=None, help="Parent dir for temporary repos")
    ap.add_argument("--single-repeats", type=int, default=3, help="Repeats for single-worker median")
    ap.add_argument(
        "--matrix",
        default="1000:1,8,32;10000:1,8,32;50000:1,4,8",
        help="Semicolon-separated 'files:w1,w2,...' schedule",
    )
    args = ap.parse_args()

    git_ver = git_version()
    tmp_parent = str(args.tmp_parent) if args.tmp_parent else None

    with tempfile.TemporaryDirectory(prefix="runbay-wt-bench-", dir=tmp_parent) as tmp:
        root = Path(tmp)
        for group in args.matrix.split(";"):
            group = group.strip()
            if not group:
                continue
            files_s, workers_s = group.split(":")
            n_files = int(files_s)
            worker_counts = [int(x) for x in workers_s.split(",") if x.strip()]

            repo = build_seed_repo(root, n_files)
            wt_root = root / f"wts_{n_files}"
            wt_root.mkdir()

            for w in worker_counts:
                if w == 1:
                    runs = []
                    for r in range(args.single_repeats):
                        runs.append(
                            measure_concurrent(
                                repo, wt_root, n_files, 1, args.filesystem, git_ver, f"s{r}"
                            )
                        )
                    med = round(statistics.median(x["wall_ms"] for x in runs), 3)
                    out = dict(runs[-1])
                    out["case"] = "worktree_single"
                    out["repeats"] = args.single_repeats
                    out["trial_wall_ms"] = [x["wall_ms"] for x in runs]
                    out["wall_ms"] = med
                    print(json.dumps(out, sort_keys=True), flush=True)
                else:
                    out = measure_concurrent(
                        repo, wt_root, n_files, w, args.filesystem, git_ver, f"w{w}"
                    )
                    print(json.dumps(out, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
