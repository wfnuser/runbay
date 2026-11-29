use crate::store::MVCCWorkspaceStore;
use anyhow::{bail, Context, Result};
use notify::event::{AccessKind, AccessMode};
use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc};
use std::time::Duration;
use walkdir::WalkDir;

impl MVCCWorkspaceStore {
    /// Track external edits to a registered workspace. Native events invalidate
    /// the source; a comparison of two captured images supplies the exact path set,
    /// including renames and coalesced or dropped events.
    pub fn new_watched(base: impl AsRef<Path>, source: impl AsRef<Path>) -> Result<Arc<Self>> {
        let source = fs::canonicalize(source)?;
        fs::create_dir_all(base.as_ref())?;
        let base = fs::canonicalize(base)?;
        if base.starts_with(&source) || source.starts_with(&base) {
            bail!("watched source overlaps its snapshot store");
        }
        let (signal, changes) = mpsc::sync_channel(1);
        let mut watcher = RecommendedWatcher::new(
            move |event: notify::Result<Event>| {
                if !matches!(
                    event,
                    Ok(Event {
                        kind: EventKind::Access(kind),
                        ..
                    }) if kind != AccessKind::Close(AccessMode::Write)
                ) {
                    let _ = signal.try_send(());
                }
            },
            Config::default().with_follow_symlinks(false),
        )?;
        watcher.watch(&source, RecursiveMode::Recursive)?;
        let store = Self::new(base, &source)?;
        *store.watcher.lock() = Some(watcher);
        let weak = Arc::downgrade(&store);
        std::thread::Builder::new()
            .name("runbay-workspace-watch".into())
            .spawn(move || {
                while changes.recv().is_ok() {
                    std::thread::sleep(Duration::from_millis(40));
                    while changes.try_recv().is_ok() {}
                    loop {
                        let Some(store) = weak.upgrade() else {
                            return;
                        };
                        if let Err(error) = store.reconcile_source(&source) {
                            eprintln!("runbay: refreshing {}: {error:#}", source.display());
                            drop(store);
                            std::thread::sleep(Duration::from_secs(1));
                        } else {
                            break;
                        }
                    }
                }
            })?;
        Ok(store)
    }
}

fn entries(root: &Path) -> Result<BTreeMap<PathBuf, fs::FileType>> {
    let mut files = BTreeMap::new();
    for entry in WalkDir::new(root).min_depth(1).follow_links(false) {
        let entry = entry?;
        files.insert(
            entry.path().strip_prefix(root)?.to_owned(),
            entry.file_type(),
        );
    }
    Ok(files)
}

fn same_entry(a: &Path, b: &Path, kind: fs::FileType) -> Result<bool> {
    if kind.is_symlink() {
        return Ok(fs::read_link(a)? == fs::read_link(b)?);
    }
    let ma = fs::symlink_metadata(a)?;
    let mb = fs::symlink_metadata(b)?;
    if ma.permissions().mode() != mb.permissions().mode() {
        return Ok(false);
    }
    if kind.is_dir() {
        return Ok(true);
    }
    if !kind.is_file() || ma.len() != mb.len() {
        return Ok(false);
    }
    let (mut left, mut right) = (fs::File::open(a)?, fs::File::open(b)?);
    let (mut x, mut y) = ([0u8; 16384], [0u8; 16384]);
    let mut remaining = ma.len();
    while remaining > 0 {
        let n = remaining.min(x.len() as u64) as usize;
        left.read_exact(&mut x[..n])?;
        right.read_exact(&mut y[..n])?;
        if x[..n] != y[..n] {
            return Ok(false);
        }
        remaining -= n as u64;
    }
    Ok(true)
}

pub(crate) fn changed_files(old: &Path, new: &Path) -> Result<(Vec<String>, Vec<String>)> {
    let mut before = entries(old)?;
    let mut changed = Vec::new();
    let as_rel = |p: &Path| {
        p.to_str()
            .map(str::to_owned)
            .context("workspace path is not UTF-8")
    };
    for (path, kind) in entries(new)? {
        if before.remove(&path) != Some(kind)
            || !same_entry(&old.join(&path), &new.join(&path), kind)?
        {
            changed.push(as_rel(&path)?);
        }
    }
    let deleted = before.keys().map(|p| as_rel(p)).collect::<Result<_>>()?;
    Ok((changed, deleted))
}
