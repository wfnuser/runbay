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

## Standalone tsserver sharing smoke benchmark (Linux)

`shared_tools_bench.py` compares **N independent TypeScript language-service
processes** with **one process serving N logical clients**. It does not use a
RunBay native shared-tool proxy, an agent adapter, or OS sandboxing. The generated
projects are small, read-only query fixtures with no default library, not a real
monorepo or an agent-density experiment. Default smoke runs 1 and 2 clients; any
positive `--clients` list (e.g. `1 2 4 8`) is supported for scaling checks
(`--version-study` still requires 2 clients).

Requirements: Python 3.10+, Node, Linux procfs with readable `smaps_rollup`, and a
locally installed TypeScript package (`lib/tsserver.js`; development target:
TypeScript 5.9.3). The benchmark never installs dependencies or calls model APIs.
Automatic typing acquisition is disabled, and each service gets a private HOME
and temporary directory. It does not edit system configuration or use GPUs.

From the repository root, set `TSSERVER_JS` to your pinned package entry point,
`RESULT_DIR` to a **new** directory under your own log/results folder, and
`BENCH_CPUS` to two permitted logical CPU IDs (e.g. `0,1`). The smoke configuration is:

```bash
taskset -c "$BENCH_CPUS" nice -n 10 timeout --signal=TERM --kill-after=5s 50s python3 -I -B beta-bench/shared_tools_bench.py --tsserver "$TSSERVER_JS" --out-dir "$RESULT_DIR" --clients 1 2 --repeats 3 --rounds 20 --timeout 5 --case-timeout 15 --sample-interval 0.05
```

On shared hosts, invoke it with your approved CPU affinity and a reduced process
priority. The services inherit these settings. Each Node process uses a 128 MiB
V8 old-space cap; this is **not** a total-process or group memory limit. There is
no cgroup hard limit. This command is for bounded smoke validation, not finding
an OOM limit. `--timeout` bounds protocol requests; `--case-timeout` bounds each
case and the separate isolation check before cancellation triggers bounded cleanup.
Ctrl-C/SIGTERM attempt cleanup of owned process groups. Escaping process groups or a forcibly
killed coordinator require external supervision; this is not an OS boundary.

Both modes use the same project paths, input contents, query sequence and number
of requests per client. All clients reach a gate before the measured warm phase.
The reported peak in-flight count includes server-side queueing: it does not mean
parallel execution inside a single tsserver. Trials alternate mode order.

Measurements:

- Protocol-ready time: process spawn through a successful `configure` response.
- First-load time per service: `open` through the first verified `quickinfo`;
  this includes project loading. All-services-loaded wall time also includes startup.
- Warm P50/P95 (nearest-rank, matching the Rust beta-bench convention), completed
  requests and throughput. One query per client is used as unmeasured warmup.
- Sampled PSS/RSS sums of service process groups, plus the separately labeled
  Python driver. Peaks are maxima of sample totals, not sums of individual peaks.
  Sampling starts after protocol readiness, so earliest startup peaks are excluded;
  the sample interval and forced phase samples are recorded. Sampling overhead is
  included in wall time. Missing memory data invalidates the case instead of
  becoming zero. RSS double-counts shared pages; PSS excludes unmapped page cache.
- Exact normalized response equality within each case and between paired modes.
  A separate A/B/A same-filename, different-project check verifies the selected
  tsconfig and workspace-specific import-alias results. Fixture hashes must remain unchanged. This does
  not establish sandbox isolation or concurrent editing/branch isolation.

This comparison measures **process reuse for the same project**. First load includes
project initialization; the warm phase times only `quickinfo`. Their difference is
not a measurement of cross-client cache reuse. No internal hit counter is collected,
so `cache_hit_rate` stays null.
`agent_density_gain` also stays null. A single shared instance can save memory
while serializing work and worsening latency; report the tradeoff without
promising a speedup or attributing it to RunBay.

`results.json` identifies the exact runner by `benchmark_sha256`; `runbay_commit` is
only the checkout baseline (null without Git). It also records configuration, tool
versions, host, per-trial results, correctness and cleanup. Query samples are buffered
and serialized after timing, including completed queries on ordinary failure. Each case retains `memory.jsonl`, `queries.jsonl`,
service PID metadata and stderr logs. Failed or interrupted cases retain partial
output. Previous output directories are rejected. Comparison should use repeated
trials rather than a single sample; generated fixtures and private service files
remain in the output directory for inspection.

### Opt-in project version study

`--version-study` selects two logical clients and runs G0/G1/G2 instead of the
normal 1/2-client matrix. Omit `--clients` or explicitly use `--clients 2`; other
explicit values are rejected before startup. Use a fresh `RESULT_DIR`. Run three trials in rotating
group order, with the same small configured project and 20 repeated queries per
client per phase:

```bash
taskset -c "$BENCH_CPUS" nice -n 10 timeout --signal=TERM --kill-after=5s 50s python3 -I -B beta-bench/shared_tools_bench.py --tsserver "$TSSERVER_JS" --out-dir "$RESULT_DIR" --version-study --repeats 3 --rounds 20 --timeout 5 --case-timeout 15 --sample-interval 0.05
```

| Group | Service setup | Query sequence |
| --- | --- | --- |
| G0 | Two independent services load the same V0 project | A's first query, B's first query, 40 repeated V0 queries |
| G1 | One service loads V0 once and serves both clients | Same two first queries and 40 repeated V0 queries |
| G2 | Same setup as G1, then one in-memory dependency edit | Same V0 sequence, first V1 query after the edit acknowledgement, then 40 repeated V1 queries |

First-query latency is measured at the client from request to response. A pending
`open` can still be loading the project when the request is sent, so this metric
can overlap with first-load time. In G0 B uses a fresh service; in G1 B uses the
service that already answered A. This compares cold versus resident project
state, not isolated query execution or internal cache hits.

G2 uses native tsserver `updateOpen`, not LSP `didChange` or a filesystem watcher.
It edits an already-open dependency without changing the files on disk. There
are no outstanding V0 queries when the edit is sent. Record edit-to-ACK and
edit-to-first-query timing along with the first response and the V1 repeated
query samples. An old first response fails immediately; the harness never polls
until the answer changes. Memory samples retain their phase labels. This checks
freshness for a single explicit edit, not Git revision switching, multi-version
isolation, or a native RunBay proxy. No cache-hit rate is reported.

### Example results

Linux x86-64, Node 24.14.1, TypeScript 5.9.3; runner SHA-256
`9401dfd77eb67adfeea5ddc71845651ac97daa91bfc5858b6a7120a556a9f519`.
All 14 tests, 12 default smoke cases and 9 version-study cases passed. All 118
memory samples were complete and none of the 29 benchmark service groups
(including the two isolation checks) remained live. The tables show medians of
three trials. PSS/RSS are sampled service-group peaks across each case; first
load uses the slowest service in each trial.

| Clients | Mode | PSS / RSS (MiB) | First load (ms) | Warm P50 / P95 (ms) | Queries/s |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Independent | 96.38 / 100.11 | 50.41 | 0.455 / 9.372 | 740 |
| 1 | Shared | 96.46 / 100.16 | 50.09 | 0.428 / 5.508 | 785 |
| 2 | Independent | 145.94 / 189.78 | 62.42 | 0.544 / 1.169 | 2955 |
| 2 | Shared | 96.45 / 100.16 | 50.67 | 0.672 / 4.013 | 1277 |

| Group | PSS / RSS (MiB) | First load (ms) | B's first client-observed response (ms) | V0 warm P50 / P95 (ms) | V0 queries/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| G0 | 151.69 / 200.41 | 50.15 | 49.365 | 0.631 / 6.001 | 1277 |
| G1 | 96.50 / 100.21 | 51.42 | 1.957 | 0.631 / 5.076 | 1509 |
| G2 | 97.21 / 100.90 | 50.72 | 1.732 | 0.638 / 3.323 | 1974 |

All three G2 trials returned V1 on the first query after ACK, without retry.
Median edit-to-ACK, first post-ACK query, and edit-to-verified-V1 times were
0.719, 3.004, and 3.715 ms, respectively. Repeated V1 queries had a median trial
P50/P95 of 0.603/5.359 ms. G1 reduced sampled PSS and B received its first
response sooner on this fixture; the latter includes any pending load in G0.
Even the single-client smoke timings differ despite identical topology.
These short runs do not establish a stable speedup or cache-hit rate.

Run the tests with the same pinned tool path exported as `TSSERVER_JS`. Set
`BENCH_TMPDIR` to an existing writable personal temporary directory; tests require
an explicit `TMPDIR` rather than silently writing to the system temporary folder.
Without `TSSERVER_JS`, the real workspace-isolation and update tests are
explicitly skipped; local regressions still cover protocol handling, timeouts,
cleanup, sampling, query-count parity, and rejection of a stale first response:

```bash
TMPDIR="$BENCH_TMPDIR" python3 -I -B beta-bench/tests/test_shared_tools_bench.py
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
2 pinned CPUs via `taskset -c 0,1 nice -n 10`, Python 3.10.12, Node 22.14.0,
TypeScript 5.9.3, `sccache 0.10.0`, `rustc 1.85.0`) are committed under
`beta-bench/artifacts/shared_tools/`:

- `tsserver_smoke.json` (runner SHA-256 `2b33536cf921dfc2...`, 12/12 passed):
  2-client median service PSS **145.13 → 93.19 MiB (−35.8%)**, RSS **193.19 → 96.67 MiB**.
- `tsserver_version_study.json` (9/9 passed):
  G0 → G1 PSS **145.21 → 93.32 MiB**, B's first response **72.93 → 2.02 ms**;
  G2 returned `V1` on the first query in 3/3 trials (median edit-to-V1 **3.81 ms**).
- `tsserver_scaling_1_to_8.json` (24/24 passed; medians of 3 trials under 2 pinned CPUs):

| Clients | Independent PSS (MiB) | Shared PSS (MiB) | PSS Saving | Independent RSS / Shared RSS (MiB) | Warm P95 Ind / Shared (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 93.20 | 93.01 | −0.2% (1.00×) | 96.6 / 96.5 | 1.87 / 1.25 |
| 2 | 145.35 | 93.26 | −35.8% (1.56×) | 193.5 / 96.7 | 10.30 / 3.93 |
| 4 | 249.60 | 93.56 | −62.5% (2.67×) | 386.9 / 96.9 | 20.01 / 4.49 |
| 8 | 456.88 | 93.73 | −79.5% (4.87×) | 773.0 / 97.1 | 42.03 / 5.56 |

- `sccache_serial_rustc185.json` (runner SHA-256 `952a62a29252331b...`, 9/9 trials & 39/39 checker runs passed on `rustc 1.85.0`):
  G0 → G1 second-worker first build hit rate **0% → 100%**, median wall time
  **257.27 → 78.48 ms (−69.5%)**, cache disk **16 → 8 KiB**; G2 edited build hit **50%**
  (`102.12 ms`, unmodified library reused, edited library rebuilt and verified `17 43`).
  All 24 Python regression tests (`15` tsserver including 2 real `tsserver` tests + `9` sccache) passed on the same host with zero residual processes.

> Caveat: The 1–8 client scaling sweep runs the same small read-only fixture under 2 pinned
> logical CPUs (where 8 independent Node processes contend for CPU, inflating independent P95).
> On large compute-heavy workspaces with abundant cores, a single shared `tsserver` still
> serializes CPU work; and cross-branch `sccache` sharing across separate RunBay CoW directories
> requires path remapping (`SCCACHE_BASEDIR` / `--remap-path-prefix`), tracked separately.
