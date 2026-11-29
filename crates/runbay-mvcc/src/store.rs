use anyhow::{anyhow, bail, Context, Result};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use walkdir::WalkDir;

use crate::branch::BranchWorkspace;
use crate::cow::{cow_clone_tree, normalize_rel_path, safe_resolve_under_root, CowMethod};

/// Validate a branch `group_id` as a safe single-component identifier (`[A-Za-z0-9_-]{1,64}`).
pub fn validate_group_id(group_id: &str) -> Result<()> {
    if group_id.is_empty() || group_id.len() > 64 {
        bail!("INVALID_GROUP_ID: group_id must be 1..=64 ASCII chars");
    }
    if !group_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        bail!("INVALID_GROUP_ID: illegal characters in group_id '{group_id}'");
    }
    Ok(())
}

fn now_unix_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MVCCSnapshot {
    pub rev: u64,
    pub snapshot_id: String,
    pub root_dir: PathBuf,
    pub changed_paths: Vec<String>,
    pub deleted_paths: Vec<String>,
    pub created_at: f64,
    pub active_leases: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchStatus {
    Active,
    Committed,
    Aborted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchHandle {
    pub branch_id: String,
    pub group_id: String,
    pub base_rev: u64,
    pub workspace_dir: PathBuf,
    pub clone_method: CowMethod,
    pub status: BranchStatus,
    pub created_at: f64,
    pub abort_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AtomicBranchCommitOutcome {
    pub committed: bool,
    pub new_snapshot: Option<MVCCSnapshot>,
    pub aborted_siblings: Vec<String>,
}

/// RAII MVCC read lease. Automatically decrements `active_leases` on Drop so leases never leak.
pub struct SnapshotLease {
    pub rev: u64,
    pub snapshot_id: String,
    pub root_dir: PathBuf,
    store: Arc<MVCCWorkspaceStore>,
}

impl Drop for SnapshotLease {
    fn drop(&mut self) {
        self.store.release_snapshot(self.rev);
    }
}

type CancelHook = Arc<dyn Fn() + Send + Sync>;

type Delta = BTreeMap<String, bool>; // true = upsert, false = delete
struct Backup {
    path: PathBuf,
    evict: Box<dyn Fn() + Send + Sync>,
}

struct StoreState {
    closed: bool,
    current_rev: u64,
    snapshots: BTreeMap<u64, MVCCSnapshot>,
    changes: BTreeMap<u64, Delta>,
    resources: HashMap<String, BranchWorkspace>,
    backups: HashMap<u64, Vec<Backup>>,
    pending_deletes: Vec<(PathBuf, bool)>,
    branches: HashMap<String, BranchHandle>,
    branch_groups: HashMap<String, Vec<String>>,
    cancel_hooks: HashMap<String, CancelHook>,
}

/// Exclusive `flock(2)` guard on a workspace store directory.
/// Explicitly calls `LOCK_UN` on drop so an unrelated thread in the middle of
/// `fork()` -> `execve()` (which transiently duplicates the `O_CLOEXEC` open
/// file description) cannot keep the lock held after the owner drops.
struct DirectoryLock(fs::File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an open file descriptor owned by this guard.
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Versioned workspaces with exact snapshot pinning and isolated speculative branches.
pub struct MVCCWorkspaceStore {
    base_dir: PathBuf,
    snapshots_dir: PathBuf,
    branches_dir: PathBuf,
    retain: usize,
    pub(crate) watcher: parking_lot::Mutex<Option<notify::RecommendedWatcher>>,
    state: RwLock<StoreState>,
    _owner: DirectoryLock,
}

impl Drop for MVCCWorkspaceStore {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        for backup in state.backups.drain().flat_map(|(_, files)| files) {
            (backup.evict)();
            if let Err(e) = fs::remove_file(&backup.path) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    eprintln!("runbay: removing {}: {e}", backup.path.display());
                }
            }
        }
    }
}

impl MVCCWorkspaceStore {
    pub fn new(base_dir: impl AsRef<Path>, initial_source: impl AsRef<Path>) -> Result<Arc<Self>> {
        Self::with_retention(base_dir, initial_source, 8)
    }

    /// Keep this many recent revisions plus any older revision still in use.
    pub fn with_retention(
        base_dir: impl AsRef<Path>,
        initial_source: impl AsRef<Path>,
        retain: usize,
    ) -> Result<Arc<Self>> {
        if retain == 0 {
            bail!("snapshot retention must include the current revision");
        }
        let source = fs::canonicalize(initial_source.as_ref())?;
        let base_dir_ref = base_dir.as_ref();
        fs::create_dir_all(base_dir_ref)?;
        let base_dir = fs::canonicalize(base_dir_ref)?;
        if base_dir.starts_with(&source) || source.starts_with(&base_dir) {
            bail!("initial source overlaps its snapshot store");
        }
        let owner = Self::claim_directory(&base_dir)?;
        for child in fs::read_dir(&base_dir)? {
            let child = child?;
            if child.file_type()?.is_dir() {
                crate::branch::remove_tree(&child.path())?;
            } else {
                fs::remove_file(child.path())?;
            }
        }
        let snapshots_dir = base_dir.join("snapshots");
        let branches_dir = base_dir.join("branches");
        fs::create_dir_all(&snapshots_dir)?;
        fs::create_dir_all(&branches_dir)?;

        let rev0_dir = snapshots_dir.join("rev_0");
        cow_clone_tree(&source, &rev0_dir)?;

        let mut initial_files: Vec<String> = Vec::new();
        for entry in WalkDir::new(&rev0_dir).follow_links(false) {
            let entry = entry?;
            if entry.file_type().is_file() {
                let rel = entry
                    .path()
                    .strip_prefix(&rev0_dir)?
                    .to_string_lossy()
                    .replace('\\', "/");
                initial_files.push(rel);
            }
        }
        initial_files.sort();

        let mut snapshots = BTreeMap::new();
        snapshots.insert(
            0,
            MVCCSnapshot {
                rev: 0,
                snapshot_id: "rev-0000".to_string(),
                root_dir: rev0_dir,
                changed_paths: initial_files,
                deleted_paths: Vec::new(),
                created_at: now_unix_f64(),
                active_leases: 0,
            },
        );

        Ok(Arc::new(Self {
            base_dir,
            _owner: owner,
            snapshots_dir,
            branches_dir,
            retain,
            watcher: parking_lot::Mutex::new(None),
            state: RwLock::new(StoreState {
                closed: false,
                current_rev: 0,
                snapshots,
                changes: BTreeMap::new(),
                resources: HashMap::new(),
                backups: HashMap::new(),
                pending_deletes: Vec::new(),
                branches: HashMap::new(),
                branch_groups: HashMap::new(),
                cancel_hooks: HashMap::new(),
            }),
        }))
    }

    pub(crate) fn reconcile_source(&self, source: &Path) -> Result<()> {
        let mut g = self.state.write();
        if g.closed {
            return Ok(());
        }
        // A single store writer owns this staging path. It also gives failed or
        // read-only captures the same retryable cleanup as retained snapshots.
        let tree = self.base_dir.join("incoming");
        let capture = (|| -> Result<Option<MVCCSnapshot>> {
            cow_clone_tree(source, &tree)?;
            let current = &g.snapshots[&g.current_rev];
            let (changed_paths, deleted_paths) =
                crate::watch::changed_files(&current.root_dir, &tree)?;
            if changed_paths.is_empty() && deleted_paths.is_empty() {
                return Ok(None);
            }
            let rev = g.current_rev + 1;
            let root_dir = self.snapshots_dir.join(format!("rev_{rev}"));
            fs::rename(&tree, &root_dir)?;
            Ok(Some(MVCCSnapshot {
                rev,
                snapshot_id: format!("rev-{rev:04}"),
                root_dir,
                changed_paths,
                deleted_paths,
                created_at: now_unix_f64(),
                active_leases: 0,
            }))
        })();
        if let Ok(Some(snap)) = capture {
            self.publish(&mut g, &snap);
            Ok(())
        } else {
            crate::branch::remove_tree(&tree)?;
            capture.map(|_| ())
        }
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn current_rev(&self) -> u64 {
        self.state.read().current_rev
    }

    pub fn latest_snapshot(&self) -> MVCCSnapshot {
        let g = self.state.read();
        g.snapshots[&g.current_rev].clone()
    }

    pub fn get_snapshot(&self, rev: u64) -> Option<MVCCSnapshot> {
        self.state.read().snapshots.get(&rev).cloned()
    }

    pub fn active_leases_for(&self, rev: u64) -> usize {
        self.state
            .read()
            .snapshots
            .get(&rev)
            .map(|s| s.active_leases)
            .unwrap_or(0)
    }

    /// Acquire an RAII MVCC read lease pinned to `rev` (or latest if `None`).
    pub fn pin_snapshot(self: &Arc<Self>, rev: Option<u64>) -> Result<SnapshotLease> {
        let mut g = self.state.write();
        if g.closed {
            bail!("workspace is closed");
        }
        let target = rev.unwrap_or(g.current_rev);
        let snap = g
            .snapshots
            .get_mut(&target)
            .ok_or_else(|| anyhow!("unknown revision {target}"))?;
        snap.active_leases += 1;
        Ok(SnapshotLease {
            rev: snap.rev,
            snapshot_id: snap.snapshot_id.clone(),
            root_dir: snap.root_dir.clone(),
            store: Arc::clone(self),
        })
    }

    fn release_snapshot(&self, rev: u64) {
        let mut g = self.state.write();
        if let Some(snap) = g.snapshots.get_mut(&rev) {
            snap.active_leases -= 1;
            if snap.active_leases == 0
                && rev <= g.current_rev.saturating_sub(self.retain as u64)
                && rev != g.current_rev
            {
                self.collect_locked(&mut g);
            }
        }
    }

    pub(crate) fn track_backup(&self, rev: u64, path: PathBuf, evict: Box<dyn Fn() + Send + Sync>) {
        self.state
            .write()
            .backups
            .entry(rev)
            .or_default()
            .push(Backup { path, evict });
    }

    fn publish(&self, g: &mut StoreState, snap: &MVCCSnapshot) {
        let delta = snap
            .changed_paths
            .iter()
            .map(|p| (p.clone(), true))
            .chain(snap.deleted_paths.iter().map(|p| (p.clone(), false)))
            .collect();
        g.changes.insert(snap.rev, delta);
        g.snapshots.insert(snap.rev, snap.clone());
        g.current_rev = snap.rev;
        self.collect_locked(g);
    }

    fn collect_locked(&self, g: &mut StoreState) {
        let floor = (g.current_rev + 1).saturating_sub(self.retain as u64);
        let protected: BTreeSet<_> = g
            .resources
            .values()
            .filter(|w| {
                matches!(
                    w.method,
                    CowMethod::LinuxOverlay | CowMethod::LinuxFuseOverlay
                )
            })
            .map(|w| w.base_rev)
            .collect();
        let expired: Vec<_> = g
            .snapshots
            .range(..floor)
            .filter_map(|(&rev, s)| {
                (s.active_leases == 0 && !protected.contains(&rev)).then_some(rev)
            })
            .collect();
        for rev in expired {
            let old = g.snapshots.remove(&rev).unwrap();
            g.pending_deletes.push((old.root_dir, true));
            for backup in g.backups.remove(&rev).unwrap_or_default() {
                (backup.evict)();
                g.pending_deletes.push((backup.path, false));
            }
            // Fold this revision's net changes into its successor. Later writes win.
            // A pinned reader may still need an exact diff across this compacted interval.
            if let Some(previous) = g.changes.remove(&rev) {
                if let Some((_, next)) = g
                    .changes
                    .range_mut((std::ops::Bound::Excluded(rev), std::ops::Bound::Unbounded))
                    .next()
                {
                    for (path, op) in previous {
                        next.entry(path).or_insert(op);
                    }
                }
            }
        }
        // No retained revision can query an interval starting before the oldest one.
        if let Some((&oldest, _)) = g.snapshots.first_key_value() {
            g.changes.remove(&oldest);
        }
        g.pending_deletes.retain(|(path, directory)| {
            let result = if *directory {
                crate::branch::remove_tree(path)
            } else {
                match fs::remove_file(path) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    result => result.map_err(Into::into),
                }
            };
            result.is_err()
        });
    }

    /// Retry any I/O failures and report pending paths rather than declaring a partial cleanup complete.
    pub fn collect_garbage(&self) -> Result<()> {
        let mut g = self.state.write();
        let terminal: Vec<_> = g
            .resources
            .keys()
            .filter(|id| g.branches[*id].status != BranchStatus::Active)
            .cloned()
            .collect();
        for id in terminal {
            self.close_resource(&mut g, &id)?;
        }
        self.collect_locked(&mut g);
        if !g.pending_deletes.is_empty() {
            bail!("snapshot cleanup pending: {:?}", g.pending_deletes);
        }
        Ok(())
    }

    /// Atomically publish a materialized snapshot with the supplied delta.
    /// Validates and normalizes ALL delta paths before cloning so failed commits leave zero artifacts.
    pub fn commit_delta(
        &self,
        upserts: &BTreeMap<String, String>,
        deletes: &[String],
        expected_base_rev: Option<u64>,
    ) -> Result<MVCCSnapshot> {
        // Pre-validate & normalize all paths before taking write lock or cloning
        let mut norm_upserts: BTreeMap<String, &String> = BTreeMap::new();
        for (raw_rel, content) in upserts {
            let norm = normalize_rel_path(raw_rel)?;
            norm_upserts.insert(norm, content);
        }
        let mut norm_deletes: Vec<String> = Vec::with_capacity(deletes.len());
        for raw_rel in deletes {
            norm_deletes.push(normalize_rel_path(raw_rel)?);
        }

        let mut g = self.state.write();
        if let Some(exp) = expected_base_rev {
            if exp != g.current_rev {
                bail!(
                    "OCC_CONFLICT: expected rev {exp}, current rev is {}",
                    g.current_rev
                );
            }
        }

        self.commit_locked(&mut g, &norm_upserts, &norm_deletes)
    }

    fn commit_locked<V: AsRef<str>>(
        &self,
        g: &mut StoreState,
        upserts: &BTreeMap<String, V>,
        deletes: &[String],
    ) -> Result<MVCCSnapshot> {
        if g.closed {
            bail!("workspace is closed");
        }
        let prev_root = g.snapshots[&g.current_rev].root_dir.clone();
        let new_rev = g.current_rev + 1;
        let new_dir = self.snapshots_dir.join(format!("rev_{new_rev}"));
        cow_clone_tree(&prev_root, &new_dir).inspect_err(|_| {
            let _ = crate::branch::remove_tree(&new_dir);
        })?;

        let apply_result: Result<(Vec<String>, Vec<String>)> = (|| {
            let mut changed = Vec::new();
            let mut deleted = Vec::new();
            for (rel, content) in upserts {
                let dst = safe_resolve_under_root(&new_dir, rel)?;
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(&dst, content.as_ref().as_bytes())?;
                changed.push(rel.clone());
            }
            for rel in deletes {
                let dst = safe_resolve_under_root(&new_dir, rel)?;
                if dst.exists() {
                    fs::remove_file(&dst)?;
                    deleted.push(rel.clone());
                }
            }
            changed.sort();
            deleted.sort();
            Ok((changed, deleted))
        })();

        let (changed, deleted) = match apply_result {
            Ok(v) => v,
            Err(e) => {
                let _ = crate::branch::remove_tree(&new_dir);
                return Err(e);
            }
        };

        let snap = MVCCSnapshot {
            rev: new_rev,
            snapshot_id: format!("rev-{new_rev:04}"),
            root_dir: new_dir,
            changed_paths: changed,
            deleted_paths: deleted,
            created_at: now_unix_f64(),
            active_leases: 0,
        };
        self.publish(g, &snap);
        Ok(snap)
    }

    /// Exact union of upserted and deleted paths across `(from_rev, to_rev]`.
    pub fn diff_between(&self, from_rev: u64, to_rev: u64) -> Result<(Vec<String>, Vec<String>)> {
        let g = self.state.read();
        let mut changed = BTreeSet::new();
        let mut deleted = BTreeSet::new();
        if from_rev > to_rev
            || !g.snapshots.contains_key(&from_rev)
            || !g.snapshots.contains_key(&to_rev)
        {
            bail!("unavailable revision interval {from_rev}..{to_rev}");
        }
        for (_, delta) in g.changes.range((
            std::ops::Bound::Excluded(from_rev),
            std::ops::Bound::Included(to_rev),
        )) {
            for (path, upsert) in delta {
                if *upsert {
                    deleted.remove(path);
                    changed.insert(path.clone());
                } else {
                    changed.remove(path);
                    deleted.insert(path.clone());
                }
            }
        }
        Ok((changed.into_iter().collect(), deleted.into_iter().collect()))
    }

    /// Fork `n_branches` isolated CoW branch workspaces off `base_rev`.
    /// Validates `group_id` as a safe identifier and rejects duplicate/reused group IDs before touching disk.
    pub fn fork_branch_group(
        &self,
        group_id: &str,
        n_branches: usize,
        base_rev: Option<u64>,
    ) -> Result<(Vec<BranchHandle>, f64)> {
        validate_group_id(group_id)?;
        let t0 = Instant::now();
        let mut g = self.state.write();
        if g.closed {
            bail!("workspace is closed");
        }
        if g.branch_groups.contains_key(group_id) {
            bail!("BRANCH_GROUP_EXISTS: group_id '{group_id}' is already reserved");
        }
        let rev = base_rev.unwrap_or(g.current_rev);
        let base_root = g
            .snapshots
            .get(&rev)
            .ok_or_else(|| anyhow!("unknown base_rev {rev}"))?
            .root_dir
            .clone();

        // Pre-validate all branch destination paths under `branches_dir` before cloning
        let mut planned: Vec<(String, PathBuf)> = Vec::with_capacity(n_branches);
        for i in 0..n_branches {
            let bid = format!("{group_id}-b{i}");
            if g.branches.contains_key(&bid) {
                bail!("BRANCH_ID_EXISTS: branch_id '{bid}' is already reserved");
            }
            let bdir = safe_resolve_under_root(&self.branches_dir, &bid)?;
            planned.push((bid, bdir));
        }

        let mut handles = Vec::with_capacity(n_branches);
        let mut ids = Vec::with_capacity(n_branches);
        let mut workspaces = Vec::new();
        for (bid, bdir) in planned {
            let workspace = BranchWorkspace::create(&base_root, bdir, rev)?;
            let handle = BranchHandle {
                branch_id: bid.clone(),
                group_id: group_id.to_owned(),
                base_rev: rev,
                workspace_dir: workspace.path.clone(),
                clone_method: workspace.method,
                status: BranchStatus::Active,
                created_at: now_unix_f64(),
                abort_reason: None,
            };
            handles.push(handle);
            ids.push(bid.clone());
            workspaces.push((bid, workspace));
        }
        // Publish only after every branch was created. Dropping the temporary vector rolls back a partial group.
        g.resources.extend(workspaces);
        for handle in &handles {
            g.branches.insert(handle.branch_id.clone(), handle.clone());
        }
        g.branch_groups.insert(group_id.to_string(), ids);
        let elapsed_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 1000.0).round() / 1000.0;
        Ok((handles, elapsed_ms))
    }

    pub fn register_branch_cancel_hook(&self, branch_id: &str, hook: CancelHook) {
        self.state
            .write()
            .cancel_hooks
            .insert(branch_id.to_string(), hook);
    }

    /// First-Valid-Commit-Wins: atomically commits winning branch and aborts all siblings.
    /// Registered cancel hooks are invoked outside the store lock to prevent deadlocks.
    pub fn try_atomic_commit_branch(
        &self,
        branch_id: &str,
        modified_rel_paths: &[String],
    ) -> Result<AtomicBranchCommitOutcome> {
        let mut aborted_siblings = Vec::new();
        let mut hooks_to_fire: Vec<CancelHook> = Vec::new();
        let new_snap: MVCCSnapshot;

        {
            let mut g = self.state.write();
            let (status, base_rev, ws_dir, group_id) = {
                let h = g
                    .branches
                    .get(branch_id)
                    .ok_or_else(|| anyhow!("unknown branch {branch_id}"))?;
                (
                    h.status.clone(),
                    h.base_rev,
                    h.workspace_dir.clone(),
                    h.group_id.clone(),
                )
            };

            if status != BranchStatus::Active {
                return Ok(AtomicBranchCommitOutcome {
                    committed: false,
                    new_snapshot: None,
                    aborted_siblings: Vec::new(),
                });
            }

            if base_rev != g.current_rev {
                let cur = g.current_rev;
                if let Some(h) = g.branches.get_mut(branch_id) {
                    h.status = BranchStatus::Aborted;
                    h.abort_reason = Some(format!("stale_base_rev:{base_rev}!=current:{cur}"));
                }
                self.release_branch(&mut g, branch_id);
                return Ok(AtomicBranchCommitOutcome {
                    committed: false,
                    new_snapshot: None,
                    aborted_siblings: Vec::new(),
                });
            }

            let mut upserts = BTreeMap::new();
            let mut deletes = Vec::new();
            for raw_rel in modified_rel_paths {
                let rel = normalize_rel_path(raw_rel)?;
                let p = safe_resolve_under_root(&ws_dir, &rel)?;
                if p.exists() {
                    upserts.insert(rel, fs::read_to_string(&p)?);
                } else {
                    deletes.push(rel);
                }
            }

            new_snap = self.commit_locked(&mut g, &upserts, &deletes)?;

            if let Some(h) = g.branches.get_mut(branch_id) {
                h.status = BranchStatus::Committed;
            }

            self.release_branch(&mut g, branch_id);
            let siblings = g.branch_groups.get(&group_id).cloned().unwrap_or_default();
            for sib_id in siblings {
                if sib_id == branch_id {
                    continue;
                }
                let mut lost = false;
                if let Some(sib) = g.branches.get_mut(&sib_id) {
                    if sib.status == BranchStatus::Active {
                        sib.status = BranchStatus::Aborted;
                        sib.abort_reason = Some(format!("lost_race_to:{branch_id}"));
                        aborted_siblings.push(sib_id.clone());
                        lost = true;
                    }
                }
                if lost {
                    self.release_branch(&mut g, &sib_id);
                    if let Some(hook) = g.cancel_hooks.get(&sib_id) {
                        hooks_to_fire.push(Arc::clone(hook));
                    }
                }
            }
        }

        // Fire cancel hooks outside lock to avoid deadlocks with streaming/worker threads
        for hook in hooks_to_fire {
            hook();
        }

        Ok(AtomicBranchCommitOutcome {
            committed: true,
            new_snapshot: Some(new_snap),
            aborted_siblings,
        })
    }

    /// Keep a completed run's inspectable output while releasing its overlay lower.
    pub fn finish_run_workspace(&self, branch_id: &str) -> Result<()> {
        let mut g = self.state.write();
        let w = g
            .resources
            .get_mut(branch_id)
            .ok_or_else(|| anyhow!("no live workspace for {branch_id}"))?;
        w.detach_lower()?;
        self.collect_locked(&mut g);
        Ok(())
    }

    fn close_resource(&self, g: &mut StoreState, id: &str) -> Result<()> {
        if let Some(w) = g.resources.get_mut(id) {
            w.close()?;
        }
        g.resources.remove(id);
        Ok(())
    }

    fn release_branch(&self, g: &mut StoreState, id: &str) {
        if let Err(error) = self.close_resource(g, id) {
            eprintln!("runbay: branch {id} cleanup pending: {error:#}");
        }
        self.collect_locked(g);
    }

    fn claim_directory(base: &Path) -> Result<DirectoryLock> {
        let owner = fs::File::open(base)?;
        // SAFETY: the directory FD remains open for the entire period of ownership.
        if unsafe { libc::flock(owner.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error()).context("workspace store already in use");
        }
        let lock = DirectoryLock(owner);
        #[cfg(target_os = "linux")]
        crate::branch::linux::recover(base)?;
        Ok(lock)
    }

    /// Delete an inactive store after a daemon restart, including any interrupted mounts.
    pub fn remove_unopened(base: &Path) -> Result<()> {
        match fs::symlink_metadata(base) {
            Ok(m) if m.file_type().is_symlink() => bail!("expected a store directory"),
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        let base = fs::canonicalize(base)?;
        let _owner = Self::claim_directory(&base)?;
        crate::branch::remove_tree(&base)
    }

    /// Drain managed mounts before the owner removes an agent directory.
    pub fn prepare_removal(&self) -> Result<()> {
        let mut g = self.state.write();
        if g.snapshots.values().any(|s| s.active_leases > 0) {
            bail!("workspace still has active leases");
        }
        g.closed = true;
        self.watcher.lock().take();
        let ids: Vec<_> = g.resources.keys().cloned().collect();
        for id in ids {
            self.close_resource(&mut g, &id)?;
        }
        #[cfg(target_os = "linux")]
        if crate::branch::linux::has_mount(&self.base_dir)? {
            bail!("workspace still has active mounts");
        }
        crate::branch::remove_tree(&self.snapshots_dir)?;
        crate::branch::remove_tree(&self.branches_dir)?;
        Ok(())
    }

    pub fn abort_branch(&self, branch_id: &str, reason: &str) {
        let mut g = self.state.write();
        if let Some(b) = g.branches.get_mut(branch_id) {
            b.status = BranchStatus::Aborted;
            b.abort_reason = Some(reason.to_string());
            self.release_branch(&mut g, branch_id);
        }
    }

    pub fn branch_status(&self, branch_id: &str) -> Option<BranchStatus> {
        self.state
            .read()
            .branches
            .get(branch_id)
            .map(|b| b.status.clone())
    }
}
