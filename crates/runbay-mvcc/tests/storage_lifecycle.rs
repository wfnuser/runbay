use anyhow::Result;
use runbay_mvcc::{MVCCWorkspaceStore, SharedOutOfSandboxDerivedProxy};
use std::{
    collections::BTreeMap,
    fs,
    sync::Arc,
    time::{Duration, Instant},
};

#[test]
fn compacted_intervals_pins_and_sqlite_backups_share_a_lifetime() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("src");
    fs::create_dir(&source)?;
    fs::write(source.join("seed.md"), "# Seed\n\nalbatross")?;
    let store = MVCCWorkspaceStore::with_retention(tmp.path().join("store"), &source, 2)?;
    let proxy_dir = tmp.path().join("index");
    let fast = SharedOutOfSandboxDerivedProxy::new(&proxy_dir, store.clone(), 8, 64)?;
    let slow = SharedOutOfSandboxDerivedProxy::new(tmp.path().join("slow"), store.clone(), 8, 64)?;
    let pin = store.pin_snapshot(None)?;
    assert!(!fast.query_at_revision(0, "albatross", 1)?.hits.is_empty());
    for rev in 1..=12 {
        let mut up = BTreeMap::from([("epoch.md".into(), format!("# epoch\n\nvalue{rev}"))]);
        let mut deletes = Vec::new();
        if rev == 1 {
            up.insert("temporary.md".into(), "fleeting".into());
        }
        if rev == 3 {
            deletes.push("temporary.md".into());
        }
        store.commit_delta(&up, &deletes, Some(rev - 1))?;
        fast.sync_to_revision(rev)?;
        if rev == 2 {
            slow.sync_to_revision(rev)?;
        }
    }
    let (changed, deleted) = store.diff_between(0, 12)?;
    assert_eq!(changed, ["epoch.md"]);
    assert_eq!(deleted, ["temporary.md"]);
    assert!(store.get_snapshot(2).is_none());
    assert!(
        slow.verify_incremental_equals_full_rebuild(&["albatross", "value12"])?
            .exact_equivalence
    );
    assert!(
        fast.verify_incremental_equals_full_rebuild(&["albatross", "value12"])?
            .exact_equivalence
    );
    assert!(fast.query_at_revision(0, "albatross", 1)?.cache_hit);
    assert_eq!(fs::read_dir(store.base_dir().join("snapshots"))?.count(), 3);
    let backup = fs::read_dir(&proxy_dir)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .ends_with("_rev_0.sqlite")
        })
        .unwrap();
    let old_root = pin.root_dir.clone();
    drop(pin);
    assert!(!old_root.exists() && !backup.exists());
    assert!(fast.query_at_revision(0, "albatross", 1).is_err());
    assert_eq!(fs::read_dir(store.base_dir().join("snapshots"))?.count(), 2);
    store.collect_garbage()
}

#[test]
fn native_watcher_handles_rename_binary_edits_and_deletion() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("source");
    fs::create_dir(&source)?;
    fs::write(source.join("old"), [1, 255, 2])?;
    fs::write(source.join("removed"), [0])?;
    let store = MVCCWorkspaceStore::new_watched(tmp.path().join("store"), &source)?;
    let old = store.pin_snapshot(None)?;
    fs::rename(source.join("old"), source.join("new"))?;
    fs::write(source.join("new"), [255, 0, 42])?;
    fs::remove_file(source.join("removed"))?;
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        let pin = store.pin_snapshot(None)?;
        let diff = store.diff_between(old.rev, pin.rev)?;
        if diff
            == (
                vec!["new".to_string()],
                vec!["old".to_string(), "removed".to_string()],
            )
        {
            assert_eq!(fs::read(pin.root_dir.join("new"))?, [255, 0, 42]);
            assert_eq!(fs::read(old.root_dir.join("old"))?, [1, 255, 2]);
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "native watcher did not publish edits: {diff:?}"
        );
        std::thread::sleep(Duration::from_millis(40));
    }
}

#[test]
fn branch_isolation_cleanup_and_stale_lower() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("source");
    fs::create_dir(&source)?;
    fs::write(source.join("seed"), "original")?;
    let store = MVCCWorkspaceStore::with_retention(tmp.path().join("store"), &source, 1)?;
    let (branches, _) = store.fork_branch_group("pair", 2, None)?;
    let mounted = matches!(
        branches[0].clone_method,
        runbay_mvcc::CowMethod::LinuxOverlay | runbay_mvcc::CowMethod::LinuxFuseOverlay
    );
    if std::env::var_os("RUNBAY_TEST_REQUIRE_OVERLAY").is_some() {
        assert!(mounted, "got {:?}", branches[0].clone_method);
    }
    fs::write(branches[0].workspace_dir.join("seed"), "changed")?;
    assert_eq!(
        fs::read_to_string(branches[1].workspace_dir.join("seed"))?,
        "original"
    );
    store.commit_delta(
        &BTreeMap::from([("seed".into(), "current".into())]),
        &[],
        Some(0),
    )?;
    let r0 = store.base_dir().join("snapshots/rev_0");
    if mounted {
        assert!(r0.exists());
    }
    assert_eq!(
        fs::read_to_string(branches[1].workspace_dir.join("seed"))?,
        "original"
    );
    assert!(
        !store
            .try_atomic_commit_branch(&branches[0].branch_id, &[])?
            .committed
    );
    store.abort_branch(&branches[1].branch_id, "done");
    store.collect_garbage()?;
    assert!(branches.iter().all(|b| !b.workspace_dir.exists()));
    assert!(!r0.exists());
    let _ = Arc::try_unwrap(store).ok().expect("store leaked");
    Ok(())
}

#[test]
fn a_second_owner_cannot_reset_a_live_store() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    fs::create_dir(&src)?;
    fs::write(src.join("original"), "one")?;
    let base = tmp.path().join("store");
    let store = MVCCWorkspaceStore::new(&base, &src)?;
    let lease = store.pin_snapshot(None)?;
    assert!(store.prepare_removal().is_err());
    assert!(MVCCWorkspaceStore::remove_unopened(&base).is_err());
    assert!(MVCCWorkspaceStore::new(&base, &src).is_err());
    assert_eq!(fs::read_to_string(lease.root_dir.join("original"))?, "one");
    drop(lease);
    store.prepare_removal()?;
    assert!(store.pin_snapshot(None).is_err());
    drop(store);
    assert_eq!(MVCCWorkspaceStore::new(&base, &src)?.current_rev(), 0);
    Ok(())
}

#[test]
fn cloned_modes_survive_and_read_only_directories_are_collectable() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dir = src.join("tools");
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("run"), b"#!/bin/sh\n")?;
    fs::set_permissions(dir.join("run"), fs::Permissions::from_mode(0o750))?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o550))?;
    let store = MVCCWorkspaceStore::with_retention(tmp.path().join("store"), &src, 1)?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o750))?;
    let first = store.pin_snapshot(None)?;
    let tools = first.root_dir.join("tools");
    assert_eq!(tools.metadata()?.permissions().mode() & 0o777, 0o550);
    assert_eq!(
        tools.join("run").metadata()?.permissions().mode() & 0o777,
        0o750
    );
    store.commit_delta(&BTreeMap::new(), &[], Some(0))?;
    let old = first.root_dir.clone();
    drop(first);
    store.collect_garbage()?;
    assert!(!old.exists());
    store.prepare_removal()?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn recover_branch_after_store_process_exit() -> Result<()> {
    if let Some(root) = std::env::var_os("RUNBAY_CRASH_TEST_ROOT") {
        let root = std::path::PathBuf::from(root);
        let store = MVCCWorkspaceStore::new(root.join("store"), root.join("src"))?;
        let (b, _) = store.fork_branch_group("interrupted", 1, None)?;
        fs::write(b[0].workspace_dir.join("private"), "uncommitted")?;
        std::process::exit(0); // Simulate loss of the whole owner, including its RAII guards.
    }
    let tmp = tempfile::tempdir()?;
    fs::create_dir(tmp.path().join("src"))?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "recover_branch_after_store_process_exit"])
        .env("RUNBAY_CRASH_TEST_ROOT", tmp.path())
        .stdout(std::process::Stdio::null())
        .status()?;
    assert!(status.success());
    let store = MVCCWorkspaceStore::new(tmp.path().join("store"), tmp.path().join("src"))?;
    assert!(!store.base_dir().join("branches/interrupted-b0").exists());
    assert!(!store.latest_snapshot().root_dir.join("private").exists());
    Ok(())
}
