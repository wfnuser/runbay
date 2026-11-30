# Workspace storage and experiments

Runbay lets multiple workers start from the same revision and write to isolated directories. On an ext4 host the expensive step used to be copying every file before a worker could start. The new branch backend mounts the immutable revision as a lower layer and gives each branch its own empty upper and work directories. Creating the branch takes a fixed number of directory and mount operations with respect to the base file count. The first write to an existing file can incur copy-up.

## Branch and revision lifetimes

- `fork_branch_group` tries kernel OverlayFS on ext4/tmpfs when the calling mount namespace permits it. An ordinary daemon can use `fuse-overlayfs` with access to `/dev/fuse` and `fusermount3`. Both give sandbox launchers a normal directory in the daemon's namespace. Other paths retain APFS clonefile, Linux reflink, and recursive copy support. Each returned handle reports its actual method.
- Committing a branch publishes the selected paths into an independent revision. Abort, stale commits and losing siblings release disposable workspaces. The daemon keeps a successful run's output accessible at its original path. On overlay it materializes that output at completion so the finished run releases its mount and lower revision. Initial import, revision publication and saving completed overlay output still do work proportional to the tree.
- The default store retains its latest eight revisions. `with_retention` sets this window. An older revision stays while a reader holds a `SnapshotLease` or a live overlay needs its lower. A queued HTTP run takes its lease at admission. Publishing a revision or releasing the last dependency triggers collection. GC removes the snapshot directory, any immutable SQLite backups, their pooled connections and their cached results. Compacted path changes still support a diff between two retained revisions. A derived-index writer that has fallen behind the window can rebuild at a retained revision with its frozen encoder.
- The daemon watches its registered source using inotify on Linux and FSEvents on macOS. Events trigger a coalesced comparison between a captured source tree and the current revision. Changed paths cover file contents, modes, directory entries and symlink targets. A rename appears as removal of the old path and addition of the new path. This mirrors the external tree as the source of truth. An external multi-file save can produce several revisions. Refresh scans the captured tree and publishes only when its contents differ.
- Deleting an agent cancels its running and queued tasks and waits up to three seconds for them to release their workspaces. If that wait times out, DELETE returns HTTP 409 and keeps the workspace available for a retry. Once the tasks exit, deletion drains managed mounts and removes the agent directory.
- After an interrupted process, reopening the store recovers its branch mounts before reseeding from the registered source. Revision history is local to that store lifetime. Long-lived pins, active overlays and separately retained run outputs have their own storage costs.

## Measurements

The APFS measurements used an Apple M5 with 32 GiB RAM and macOS 26.5 (arm64). Linux ran in a Debian 13 arm64 VM with two vCPUs, 2 GiB RAM, kernel 6.12.115, fuse-overlayfs 1.14 and bubblewrap 0.12. ext4 was on the VM disk. Btrfs and reflink-enabled XFS used separate loop-backed volumes. The two environments have different I/O paths, so cross-host times are descriptive.

### What does an ext4 branch save?

Each comparison starts from the same revision on the same ext4 filesystem. One request creates one branch. Five paired trials per size alternate the order of eager copy and Runbay. The table reports median milliseconds. Creating the seed, editing the fork to verify isolation, and cleanup are outside the timing interval. [Paired measurements](../beta-bench/artifacts/storage/paired-ext4.jsonl)

| Files | Eager full copy (ms) | Rootless FUSE branch (ms) | Copy time / branch time |
| ---: | ---: | ---: | ---: |
| 1,000 | 6.75 | 1.75 | 3.9× |
| 10,000 | 71.26 | 1.76 | 40.5× |
| 50,000 | 433.64 | 3.49 | 124.1× |

### What changes at 32 concurrent workers?

Each worker starts at a barrier and calls the public fork API on one store. All workers write different contents to the same relative file after the timer stops. The harness checks the base and every sibling, then aborts each branch. The table shows wall-clock milliseconds to return all 32 branches. Each filesystem, file count and concurrency combination was sampled once. The raw file includes all 48 combinations at 4, 8, 16 and 32 workers plus individual request latencies. The fixtures use eight-byte files grouped into directories of 256. [Scaling matrix](../beta-bench/artifacts/storage/fork.jsonl)

| Filesystem and observed method | 1,000 files | 10,000 files | 50,000 files |
| --- | ---: | ---: | ---: |
| APFS, `apfs_clonefile_syscall` | 183.5 | 2,371.9 | 11,303.2 |
| ext4, `linux_fuse_overlayfs` | 96.6 | 88.3 | 265.1 |
| Btrfs, `linux_ficlone_ioctl` | 638.1 | 3,158.4 | 16,391.1 |
| XFS, `linux_ficlone_ioctl` | 322.1 | 3,486.6 | 29,376.3 |

The ext4 path creates empty layers regardless of base file count. Concurrent requests still contend on the store lock and pay for individual mounts. APFS cloning and per-file Btrfs/XFS reflinks share data blocks while creating directory entries. Separate smoke tests also checked kernel OverlayFS in a mapped user/mount namespace and FUSE on tmpfs. [Backend records](../beta-bench/artifacts/storage/backend-smoke.jsonl)

### How does `git worktree` compare on the same APFS host?

Using the identical eight-byte `d{i // 256}/f{i}` fixture committed into a local Git repository (`git 2.55.0`) on the same Apple M5 APFS host, `git worktree add --detach` must still unpack and materialize every working-tree file into fresh private inodes (`unique_inodes == workers`, `same_inode_as_base == false`). Under barrier-synchronized concurrent calls, Git can also hit transient `.git/worktrees/*/commondir` scan races (`git_race_retries` recorded transparently). [Worktree APFS records](../beta-bench/artifacts/storage/worktree-apfs.jsonl)

| Files | Single-worker median (ms) | 8 concurrent wall (ms) | 32 concurrent wall (ms) | Unique inodes / base shared |
| ---: | ---: | ---: | ---: | --- |
| 1,000 | 87.8 | 408.2 | 1,692.4 | N/N · 0 shared |
| 10,000 | 556.9 | 3,856.9 | 15,837.3 | N/N · 0 shared |
| 50,000 | 4,942.9 | 18,285.9 | — (4w: 6,348.1) | N/N · 0 shared |

At 50,000 files and 8 concurrent workers on the same APFS host, `git worktree` takes **18.3 s** (6.2× slower than same-host `APFS clonefile` at 2.96 s, and 482× slower than Linux `ext4` rootless `fuse-overlayfs` at 37.9 ms) while sharing zero inodes with the base tree or siblings.

### How much resident memory do hardlinks share?

Concurrent bubblewrap processes read and touch every page of a 4 MiB file, then keep their mappings resident until every process has sampled procfs. The private case writes separate files. The shared case materializes the same L0 content hash into every sandbox. PSS apportions a shared page across its mappings. RSS counts the entire mapping in each process. The small shortfall from 4 MiB in summed shared PSS reflects per-process KiB rounding. [Memory samples](../beta-bench/artifacts/storage/memory.jsonl)

| Readers | Layout | Distinct inodes | File PSS (MiB) | File RSS (MiB) | Total worker PSS (MiB) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 20 | private | 20 | 80.00 | 80 | 203.6 |
| 20 | shared | 1 | 3.98 | 80 | 127.5 |
| 50 | private | 50 | 200.00 | 200 | 502.3 |
| 50 | shared | 1 | 3.96 | 200 | 306.3 |

### Can a writer reclaim history while readers use old revisions?

One writer updates the same marker in two Markdown files on every commit. Sixteen threads mix revision zero, the current revision and the preceding revision. A reader checks both file bodies across a yield and both returned SQLite search bodies against its lease. The writer samples history after each publication. Allocated history counts filesystem blocks in the retained revision trees and finalized backup DBs. The live index, its WAL, and saved run outputs are outside this measure. The retention window is three, with a long-lived extra pin on revision zero until the end. [Churn records](../beta-bench/artifacts/storage/churn.jsonl)

| Target (commits/s) | Achieved (commits/s) | Verified reads | Torn reads | Peak revision dirs | Peak / final allocated history (KiB) | Final roots / DBs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 10.0 | 1,166,855 | 0 | 4 | 244 / 184 | 3 / 3 |
| 50 | 49.9 | 223,316 | 0 | 4 | 244 / 184 | 3 / 3 |

Each run committed 80 revisions. An HTTP regression separately holds a run in the queue at revision 1, advances the source to revision 12, then verifies that the run reads version 1, its output survives completion and revision 1 is reclaimed.

## Reproduce

Use a release build for measurements. On Linux the ordinary-user ext4 run needs a working FUSE device and the `fuse-overlayfs` and `fuse3` packages. The memory experiment also uses `bubblewrap`, Python 3 and procfs. Set `EXT4_DIR`, `BTRFS_DIR` and `XFS_DIR` to writable directories on the respective mounted filesystems. Enable reflinks on XFS. The scaling experiment can create over 1.6 million small files at the largest setting on a filesystem that clones each entry. Each invocation cleans up its own temporary directory.

```sh
cargo build --release --locked -p runbay-mvcc --example storage_study
study=target/release/examples/storage_study

for volume in "$EXT4_DIR" "$BTRFS_DIR" "$XFS_DIR"; do
  findmnt -T "$volume" -n -o FSTYPE
  for files in 1000 10000 50000; do
    "$study" fork "$volume" "$files" 4,8,16,32
  done
done

for files in 1000 10000 50000; do
  "$study" paired "$EXT4_DIR" "$files" 5
done
for hz in 10 50; do
  "$study" churn "$EXT4_DIR" "$hz" 16 80
done
python3 scripts/bench/storage_pss.py "$study" "$EXT4_DIR"
TMPDIR="$EXT4_DIR" RUNBAY_TEST_REQUIRE_OVERLAY=1 cargo test --locked -p runbay-mvcc --test storage_lifecycle
unshare --user --map-root-user --mount --propagation private "$study" fork "$EXT4_DIR" 1000 4
```

On macOS, set `APFS_DIR` to a writable directory on APFS. The repository's daemon integration test exercises a queued run through the HTTP API while native file events advance its source revision.

```sh
for files in 1000 10000 50000; do
  "$study" fork "$APFS_DIR" "$files" 4,8,16,32
done
python3 -B scripts/bench/worktree_bench.py --filesystem APFS
cargo test --workspace --locked queued_run_keeps_its_external_workspace_revision
```
