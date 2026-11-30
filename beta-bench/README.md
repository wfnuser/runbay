# Runbay Beta Bench

Reproducible Rust component benchmark, correctness harness, and live HTTP daemon execution check for Runbay.

Measurement categories are explicitly labeled in the JSON output so real OS/daemon execution is never conflated with trace replays or policy simulations:

- **Correctness Oracle (`real_os_kernel_exec`)**:
  - 7-check cross-platform OS subprocess isolation (macOS Seatbelt `sandbox-exec` / Linux `bubblewrap`) including global outside-workspace write denial + bare-vs-sandboxed spawn overhead;
  - Poisoned worker slot quarantine (`QuarantineRegistry`);
  - MVCC exact snapshot pinning + SQLite online-backup WAL preservation;
  - Incremental-vs-full derived index equivalence (`file_hashes`, `blocks`, ordered FTS5 BM25, frozen-encoder vectors);
  - `CancelToken` / `GuardedRunSink` strict late-event rejection;
  - Real OS-sandboxed subprocess -> Rust `SecretlessLoopbackGateway` end-to-end verification (macOS loopback TCP + Seatbelt; Linux `--unshare-net` + bound Unix domain socket), enforcing direct outbound internet denial (`1.1.1.1`) on **both** platforms.
- **Live Daemon HTTP Execution Check (`real_daemon_http_e2e`)**:
  - Spawns the compiled `runbayd` binary on an ephemeral loopback port (`--port 0`) with `--enable-fixture-adapter`, then executes `POST /agents` -> `POST /agents/:id/run` -> `GET /runs/:id/events` (SSE) -> `GET /runs/:id` -> `DELETE /agents/:id`, verifying real OS sandboxing, direct-network denial, secretless gateway injection, and clean teardown.
  - Note: Comprehensive black-box daemon tests (auth, boundaries, failure, cancellation, grandchild process-group reaping, SSE disconnect/reconnect, live queue `429`, timeout, restart recovery, and real `codex` binary gateway execution) live in `crates/runbayd/tests/daemon_e2e.rs`.
- **L0 / L1 / L2 Scaling (`real_os_kernel_exec`)**:
  - `100 / 500 / 1200`-file workspace provisioning (Full Copy vs OS CoW `clonefile(2)` / `FICLONE` vs L0 CAS hardlink inode sharing);
  - 8-worker duplicated index build vs shared L2 versioned proxy.
- **Concurrent MVCC Snapshot Throughput (`real_os_kernel_exec`)**:
  - Multi-threaded (`1 / 4 / 8 / 16` OS threads) parallel uncached FTS5 + dense vector reads against pinned snapshots.
- **Trace-Driven Replay & Scheduling (`real_trace_replay`, `controlled_stress_simulation`)**:
  - Mid-stream tool-call prewarm overlap paired with real Rust CoW + L2 delta sync;
  - Speculative 4-branch CoW fork + early-abort replay (simulated from 6 recorded LLM traces);
  - Concurrent burst churn saturation (`10% / 30% / 50%` churn, simulated arrival model);
  - 4-policy scheduler comparison (`fifo`, `priority_aging`, `warm_env_affinity`, `dual_cache_ttl_aware`) — discrete-event simulation only, **not** live daemon policy execution.

## Quick Run

```bash
# Run all workspace unit, OS sandbox, and black-box daemon E2E tests (zero API cost)
cargo test --workspace --locked

# Build release binaries and run Beta Bench + live HTTP daemon check
cargo build -p runbayd -p runbay-beta-bench --release --locked
target/release/beta-bench \
  --runbayd-bin target/release/runbayd \
  --traces beta-bench/fixtures/recorded_llm_traces.json \
  --out beta-bench/artifacts/beta_bench_results.json
```

## Standalone local sccache benchmark (Linux)

`build_cache_bench.py` compares two **serial** logical workers using private
(G0) or shared (G1) local disk caches. G2 repeats G1, edits one of two independent
libraries, then rebuilds. It does not use a RunBay proxy or shared Cargo target
and does not measure concurrent compilation or cross-checkout cache reuse.

Requirements: Python 3.10+, Linux procfs, GNU `/usr/bin/time`, a local `rustc`
(validated with 1.75.0 and 1.85.0; pass `--strict-versions` to enforce exact
`sccache 0.10.0` + `rustc 1.75.0`), its local linker, and an already available
[sccache v0.10.0](https://github.com/mozilla/sccache/releases/tag/v0.10.0).
The benchmark installs nothing. Use absolute paths for `SCCACHE_BIN`, a **new**
`RESULT_DIR` under a writable personal directory, and an existing, short personal
`SOCKET_PARENT`; `BENCH_CPUS` is a permitted list of at most two logical CPU IDs.

```bash
taskset -c "$BENCH_CPUS" nice -n 10 timeout --signal=TERM --kill-after=8s 90s python3 -I -B beta-bench/build_cache_bench.py --rustc /usr/bin/rustc --sccache "$SCCACHE_BIN" --out-dir "$RESULT_DIR" --socket-parent "$SOCKET_PARENT" --repeats 3
```

The fixture builds two `rlib`s directly with `rustc` and no incremental flags.
Workers use the same compiler, flags, and canonical source directory (this
sccache version hashes the working directory). Each build has a new output
folder. All groups start with new empty caches; order rotates across trials.
The sequence is A cold, B first, A hot, B hot; only G2 appends B edited. Each
library must produce exactly one hit or miss in the per-request JSON stats
including one completed cache write for each miss. Every build is separately
linked and executed to validate its outputs; this check is outside the measured
library compile wall time and hit-rate denominator. Here cold/hot refer to
sccache artifacts, not Linux page caches.

Each owned server runs in the foreground on a private Unix socket with only a
local 64 MiB disk cache. Paths that are not valid UTF-8 are rejected before
startup so sccache cannot fall back to its default TCP endpoint. The runner enforces at most two logical CPUs, nice 10
or lower priority, and one compile at a time. A 512 MiB sampled RSS stop threshold
and 512 MiB checked output allocation are safeguards, not kernel limits or disk
quotas. Termination and timeouts clean up the owned process groups.

Raw per-library statistics, commands and build outcomes are in `results.json`
and each trial's `result.json`. `memory.jsonl` holds sampled aggregate PSS/RSS of
both resident cache groups (one in shared modes) and the active compile group;
short-lived tasks may exit between samples. These peaks are sampled lower bounds.
For each cache miss the driver counts samples of the actual Rust link-emitting
compile (not dependency or file-name probes). `memory_is_partial` flags a build
when at least one miss's compiler was never sampled; do not compare such peaks
unconditionally with covered builds.

The CPU estimate adds GNU `time` for the compile client tree to procfs deltas
for the cache servers and their reaped children. The server window includes
post-compile stats RPC handling and cache write completion, but excludes the
stats clients' own CPU. Wall time is the sum of the two compiler-wrapper calls,
not startup or extra stats reads. Disk counts allocated blocks in the cache
directories, not artifact outputs.

### Example sccache results

Rust 1.75.0, real sccache 0.10.0; runner SHA-256
`5efd36c4e1e821a4f090870756df4d64a0d9de24e5570e60351301b9e157622b`.
All 6 tests and 9 trials passed. Out of 78 library requests there were 51 hits,
27 misses and no bypasses or cache errors. All 39 linked checker programs
produced the expected output. Over 231 memory samples, 15 of 27 miss compilers
were observed. The table shows medians of three trials except the compiler
coverage column, which counts misses over all three trials. CPU is an estimate
including server-side stats handling; PSS/RSS are sampled lower bounds, with
partial coverage where indicated, not an apples-to-apples compiler peak.

| Group and stage | H/M | Hit rate | Wall (ms) | Est. CPU user/sys (ms) | Sampled PSS/RSS (MiB) | Miss compilers observed | Cache (KiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| G0 B first | 0/2 | 0% | 173.22 | 70/90 | 103.08/118.61 (partial) | 4/6 | 16 |
| G1 B first | 2/0 | 100% | 59.65 | 20/30 | 58.56/67.68 | N/A | 8 |
| G0 B hot | 2/0 | 100% | 67.98 | 20/30 | 57.67/73.20 | N/A | 16 |
| G1 B hot | 2/0 | 100% | 66.81 | 20/30 | 12.34/17.98 | N/A | 8 |
| G2 B edited | 1/1 | 50% | 94.00 | 30/50 | 98.75/107.61 | 3/3 | 12 |

In every trial, A's first build missed for both libraries; each worker's hot
build hit for both. B's first build reused A's outputs only with sharing. In
G2 the unmodified library hit, the edited one missed, and the checker returned
`17 43` instead of `17 29`. Short fixture timings and sampled memory are
illustrative; they are not production speedup or density estimates.

```bash
TMPDIR="$BENCH_TMPDIR" python3 -I -B beta-bench/tests/test_build_cache_bench.py
```

### Independent Linux reproduction & committed artifacts

Sanitized raw JSON outputs from an independent Linux x86-64 reproduction (kernel 5.15,
2 pinned CPUs via `taskset -c 0,1 nice -n 10`, Python 3.10.12, `sccache 0.10.0`, `rustc 1.85.0`)
are committed under `beta-bench/artifacts/shared_tools/`:

- `sccache_serial_rustc185.json` (runner SHA-256 `952a62a29252331b...`, 9/9 trials & 39/39 checker runs passed on `rustc 1.85.0`):
  G0 → G1 second-worker first build hit rate **0% → 100%**, median wall time
  **257.27 → 78.48 ms (−69.5%)**, cache disk **16 → 8 KiB**; G2 edited build hit **50%**
  (`102.12 ms`, unmodified library reused, edited library rebuilt and verified `17 43`).
  All 9 `sccache` Python regression tests passed on the same host with zero residual processes.

> Caveat: Cross-branch `sccache` sharing across separate RunBay CoW directories requires path
> remapping (`SCCACHE_BASEDIR` / `--remap-path-prefix` or canonical in-sandbox `/workspace` mounts),
> tracked separately in GitHub Issue #14. For broader heavy-tool / LSP sharing design trade-offs
> across diverged CoW branches (and why the standalone read-only `tsserver` benchmark was removed),
> see Issue #16.
