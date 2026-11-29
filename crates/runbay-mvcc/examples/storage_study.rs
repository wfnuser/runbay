//! Reproducible storage experiments. See docs/storage.md for commands and units.
use anyhow::{bail, ensure, Context, Result};
use runbay_mvcc::{L0ContentAddressedStore, MVCCWorkspaceStore, SharedOutOfSandboxDerivedProxy};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Barrier,
    },
    thread,
    time::{Duration, Instant},
};
use walkdir::WalkDir;

fn seed(root: &Path, files: usize) -> Result<std::path::PathBuf> {
    let src = root.join("seed");
    fs::create_dir(&src)?;
    for i in 0..files {
        let dir = src.join(format!("d{}", i / 256));
        if i % 256 == 0 {
            fs::create_dir(&dir)?;
        }
        fs::write(dir.join(format!("f{i}")), i.to_le_bytes())?;
    }
    Ok(src)
}

fn paired(parent: &Path, files: usize, repeats: usize) -> Result<()> {
    ensure!(files > 0 && repeats > 0);
    let tmp = tempfile::tempdir_in(parent)?;
    let src = seed(tmp.path(), files)?;
    let store = MVCCWorkspaceStore::new(tmp.path().join("store"), src)?;
    let base = store.pin_snapshot(None)?;
    let copy = tmp.path().join("eager");
    for rep in 0..repeats {
        for overlay in [rep % 2 == 0, rep % 2 != 0] {
            let start = Instant::now();
            let (branch, dir, method) = if overlay {
                let (mut b, _) =
                    store.fork_branch_group(&format!("pair{rep}"), 1, Some(base.rev))?;
                let b = b.remove(0);
                (Some(b.branch_id), b.workspace_dir, b.clone_method.as_str())
            } else {
                runbay_mvcc::copy_dir_recursive(&base.root_dir, &copy)?;
                (None, copy.clone(), "eager_full_copy")
            };
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            fs::write(dir.join("d0/f0"), b"changed")?;
            ensure!(fs::read(base.root_dir.join("d0/f0"))? == 0_usize.to_le_bytes());
            if let Some(id) = branch {
                store.abort_branch(&id, "done");
            } else {
                fs::remove_dir_all(dir)?;
            }
            println!(
                "{}",
                json!({"case":"paired","files":files,"repetition":rep,"method":method,"ms":ms})
            );
        }
    }
    Ok(())
}

fn branching(parent: &Path, files: usize, counts: &str) -> Result<()> {
    let root = tempfile::tempdir_in(parent)?;
    let src = seed(root.path(), files)?;
    let store = MVCCWorkspaceStore::new(root.path().join("store"), &src)?;
    for workers in counts.split(',') {
        let n: usize = workers.parse()?;
        ensure!(n > 0 && files > 0);
        let gate = Barrier::new(n + 1);
        let (branches, wall) = thread::scope(|s| -> Result<_> {
            let mut threads = Vec::new();
            for i in 0..n {
                let (gate, store) = (&gate, &store);
                threads.push(s.spawn(move || -> Result<_> {
                    gate.wait();
                    let (mut group, ms) = store.fork_branch_group(&format!("n{n}_{i}"), 1, None)?;
                    Ok((group.remove(0), ms))
                }));
            }
            let start = Instant::now();
            gate.wait();
            let all = threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Result<Vec<_>>>()?;
            Ok((all, start.elapsed().as_secs_f64() * 1000.0))
        })?;
        for (i, (b, _)) in branches.iter().enumerate() {
            ensure!(fs::read(b.workspace_dir.join("d0/f0"))? == 0_usize.to_le_bytes());
            fs::write(
                b.workspace_dir.join("d0/f0"),
                i.wrapping_add(1).to_le_bytes(),
            )?;
        }
        ensure!(fs::read(store.latest_snapshot().root_dir.join("d0/f0"))? == 0_usize.to_le_bytes());
        for (i, (b, _)) in branches.iter().enumerate() {
            ensure!(fs::read(b.workspace_dir.join("d0/f0"))? == (i + 1).to_le_bytes());
        }
        let methods: std::collections::BTreeSet<_> = branches
            .iter()
            .map(|(b, _)| b.clone_method.as_str())
            .collect();
        let mut latencies: Vec<f64> = branches.iter().map(|(_, ms)| *ms).collect();
        latencies.sort_by(f64::total_cmp);
        for (b, _) in &branches {
            store.abort_branch(&b.branch_id, "benchmark_complete");
            ensure!(!b.workspace_dir.exists());
        }
        println!(
            "{}",
            json!({"case":"fork","files":files,"workers":n,"methods":methods,"wall_ms":wall,"latencies_ms":latencies,"isolated":true})
        );
    }
    Ok(())
}

/// Allocated bytes for retained revision trees and finalized history DBs on the test volume.
fn history_usage(roots: &Path, index: &Path) -> Result<(u64, u64, usize)> {
    use std::os::unix::fs::MetadataExt;
    let mut bytes = 0;
    let mut backup_len = 0;
    let mut count = 0;
    for entry in WalkDir::new(roots) {
        match entry.and_then(|e| e.metadata()) {
            Ok(meta) => bytes += meta.blocks() * 512,
            Err(e)
                if e.io_error()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => {}
            Err(e) => return Err(e.into()),
        }
    }
    for entry in fs::read_dir(index)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("hist_") && name.ends_with(".sqlite") {
            match entry.metadata() {
                Ok(meta) => {
                    bytes += meta.blocks() * 512;
                    backup_len += meta.len();
                    count += 1;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok((bytes, backup_len, count))
}

fn churn(parent: &Path, hz: usize, readers: usize, commits: usize) -> Result<()> {
    ensure!(hz > 0 && readers > 0 && commits > 0);
    let tmp = tempfile::tempdir_in(parent)?;
    let src = tmp.path().join("src");
    let index = tmp.path().join("index");
    fs::create_dir(&src)?;
    for f in ["a.md", "b.md"] {
        fs::write(src.join(f), "marker0")?;
    }
    let store = MVCCWorkspaceStore::with_retention(tmp.path().join("store"), &src, 3)?;
    let proxy = SharedOutOfSandboxDerivedProxy::new(&index, Arc::clone(&store), 8, 16)?;
    let stop = AtomicBool::new(false);
    let gate = Barrier::new(readers + 1);
    let fixed = store.pin_snapshot(Some(0))?;
    let start = Instant::now();
    let mut peak_roots = 0;
    let mut peak_history_bytes = 0;
    let mut peak_allocated_bytes = 0;
    let snapshots = store.base_dir().join("snapshots");
    let reads = thread::scope(|scope| -> Result<usize> {
        let mut threads = Vec::new();
        for id in 0..readers {
            let (store, proxy, gate, stop) = (&store, &proxy, &gate, &stop);
            threads.push(scope.spawn(move || -> Result<usize> {
                let mut count = 0;
                gate.wait();
                while !stop.load(Ordering::Acquire) {
                    let lease = match (id + count) % 3 {
                        0 => store.pin_snapshot(Some(0))?,
                        1 => store.pin_snapshot(None)?,
                        _ => store
                            .pin_snapshot(Some(store.current_rev().saturating_sub(1)))
                            .or_else(|_| store.pin_snapshot(None))?,
                    };
                    let expected = format!("marker{}", lease.rev);
                    let a = fs::read_to_string(lease.root_dir.join("a.md"))?;
                    thread::yield_now();
                    let b = fs::read_to_string(lease.root_dir.join("b.md"))?;
                    ensure!(a == expected && b == expected, "torn workspace read");
                    let hits = proxy
                        .query_at_revision_uncached(lease.rev, &expected, 2)?
                        .hits;
                    ensure!(
                        hits.len() == 2
                            && hits.iter().all(|hit| hit.body.trim() == expected)
                            && hits[0].rel_path != hits[1].rel_path,
                        "inconsistent historical index at {}",
                        lease.rev
                    );
                    count += 1;
                }
                Ok(count)
            }));
        }
        gate.wait();
        let write = (|| -> Result<()> {
            for rev in 1..=commits {
                let target = start + Duration::from_secs_f64(rev as f64 / hz as f64);
                thread::sleep(target.saturating_duration_since(Instant::now()));
                let value = format!("marker{rev}");
                let up = BTreeMap::from([("a.md".into(), value.clone()), ("b.md".into(), value)]);
                store.commit_delta(&up, &[], Some(rev as u64 - 1))?;
                proxy.sync_to_revision(rev as u64)?;
                peak_roots = peak_roots.max(fs::read_dir(&snapshots)?.count());
                let (allocated, backup_len, _) = history_usage(&snapshots, &index)?;
                peak_history_bytes = peak_history_bytes.max(backup_len);
                peak_allocated_bytes = peak_allocated_bytes.max(allocated);
            }
            Ok(())
        })();
        stop.store(true, Ordering::Release);
        write?;
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    })?;
    drop(fixed);
    store.collect_garbage()?;
    let roots = fs::read_dir(&snapshots)?.count();
    let (final_allocated, _, backups) = history_usage(&snapshots, &index)?;
    ensure!(roots <= 3 && backups <= 3 && reads > 0);
    println!(
        "{}",
        json!({"case":"churn","target_hz":hz,"elapsed_secs":start.elapsed().as_secs_f64(),"readers":readers,"commits":commits,"consistent_reads":reads,"torn_reads":0,"peak_revision_dirs":peak_roots,"peak_backup_bytes":peak_history_bytes,"peak_history_allocated_bytes":peak_allocated_bytes,"final_history_allocated_bytes":final_allocated,"final_revision_dirs":roots,"final_backups":backups})
    );
    Ok(())
}

fn l0(parent: &Path, n: usize, mib: usize) -> Result<()> {
    let store = L0ContentAddressedStore::new(parent.join("cas"))?;
    let data: Vec<u8> = (0..mib * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    let (digest, _) = store.put_bytes(&data)?;
    let manifest = BTreeMap::from([("data".into(), digest)]);
    for i in 0..n {
        store.materialize_hardlink_tree(&manifest, &parent.join(format!("shared/{i}")))?;
        let dest = parent.join(format!("private/{i}"));
        fs::create_dir_all(&dest)?;
        fs::write(dest.join("data"), &data)?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<_> = std::env::args().skip(1).collect();
    let num =
        |i: usize| -> Result<usize> { Ok(a.get(i).context("missing numeric argument")?.parse()?) };
    let root = Path::new(
        a.get(1)
            .context("expected an existing experiment directory")?,
    );
    match a[0].as_str() {
        "fork" => branching(
            root,
            num(2)?,
            a.get(3).context("expected comma-separated worker counts")?,
        ),
        "paired" => paired(root, num(2)?, num(3)?),
        "churn" => churn(root, num(2)?, num(3)?, num(4)?),
        "l0" => l0(root, num(2)?, num(3)?),
        _ => bail!("expected fork, paired, churn or l0"),
    }
}
