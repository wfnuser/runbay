use crate::cow::{cow_clone_tree, CowMethod};
use anyhow::{Context, Result};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Owns the disposable branch directory and, when mounted, its writable layer.
/// The immutable lower revision must outlive this object.
pub(crate) struct BranchWorkspace {
    pub path: PathBuf,
    pub method: CowMethod,
    pub base_rev: u64,
    closed: bool,
    #[cfg(target_os = "linux")]
    layers: Option<PathBuf>,
}

impl BranchWorkspace {
    pub fn create(lower: &Path, path: PathBuf, base_rev: u64) -> Result<Self> {
        #[cfg(target_os = "linux")]
        if let Some((method, layers)) = linux::mount_branch(lower, &path)? {
            return Ok(Self {
                path,
                method,
                base_rev,
                closed: false,
                layers: Some(layers),
            });
        }
        let method = cow_clone_tree(lower, &path).inspect_err(|_| {
            let _ = remove_tree(&path);
        })?;
        Ok(Self {
            path,
            method,
            base_rev,
            closed: false,
            #[cfg(target_os = "linux")]
            layers: None,
        })
    }

    /// The daemon exposes a successful run's workspace after the worker exits.
    /// Replace a mounted view with an independent tree at the same public path.
    pub fn detach_lower(&mut self) -> Result<()> {
        #[cfg(target_os = "linux")]
        if self.layers.is_some() {
            let staging = tempfile::tempdir_in(self.path.parent().unwrap())?;
            let tree = staging.path().join("output");
            let status = std::process::Command::new("cp")
                .args(["-a", "--"])
                .arg(&self.path)
                .arg(&tree)
                .status()?;
            if !status.success() {
                anyhow::bail!(
                    "cannot preserve completed branch {} ({status})",
                    self.path.display()
                );
            }
            self.close()?;
            fs::rename(tree, &self.path)?;
            self.method = CowMethod::FullCopyFallback;
            self.closed = false;
        }
        Ok(())
    }

    pub fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        if let Some(layers) = &self.layers {
            linux::unmount(&self.path, layers, self.method)?;
            self.layers = None;
            self.closed = true;
            return Ok(());
        }
        remove_tree(&self.path)?;
        self.closed = true;
        Ok(())
    }
}

impl Drop for BranchWorkspace {
    fn drop(&mut self) {
        if let Err(err) = self.close() {
            eprintln!("runbay: releasing branch {}: {err:#}", self.path.display());
        }
    }
}

pub(crate) fn remove_tree(path: &Path) -> Result<()> {
    let mut result = fs::remove_dir_all(path);
    if matches!(&result, Err(e) if e.kind() == io::ErrorKind::PermissionDenied) {
        use std::os::unix::fs::PermissionsExt;
        for entry in walkdir::WalkDir::new(path).follow_links(false) {
            let entry = entry?;
            if entry.file_type().is_dir() {
                let mode = entry.metadata()?.permissions().mode();
                fs::set_permissions(entry.path(), fs::Permissions::from_mode(mode | 0o700))?;
            }
        }
        result = fs::remove_dir_all(path);
    }
    match result {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("removing {}", path.display())),
    }
}

#[cfg(target_os = "linux")]
pub(crate) mod linux {
    use super::*;
    use anyhow::bail;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;
    use std::process::{Command, Stdio};

    fn fs_type(path: &Path) -> io::Result<libc::c_long> {
        let path = CString::new(path.as_os_str().as_bytes())?;
        let mut stat = std::mem::MaybeUninit::uninit();
        // SAFETY: NUL-terminated path and a writable statfs buffer.
        if unsafe { libc::statfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { stat.assume_init() }.f_type)
    }

    pub(crate) fn overlay_candidate(path: &Path) -> bool {
        matches!(fs_type(path), Ok(0xef53 | 0x01021994))
    }

    pub(super) fn mount_branch(lower: &Path, dst: &Path) -> Result<Option<(CowMethod, PathBuf)>> {
        // ext4 and tmpfs usually lack reflinks. Avoid even walking the source tree here.
        if !overlay_candidate(lower) {
            return Ok(None);
        }
        let layers = dst
            .parent()
            .unwrap()
            .join(".overlay")
            .join(dst.file_name().unwrap());
        if [lower, layers.as_path()].iter().any(|p| match p.to_str() {
            Some(s) => s.contains([',', ':', '\\']),
            None => true,
        }) {
            return Ok(None); // Mount options cannot safely represent every Unix path.
        }
        let upper = layers.join("upper");
        let work = layers.join("work");
        fs::create_dir_all(layers.parent().unwrap())?;
        fs::create_dir(&layers)?;
        let result = (|| -> Result<_> {
            fs::create_dir(&upper)?;
            fs::create_dir(&work)?;
            fs::create_dir(dst)?;
            let opts = format!(
                "lowerdir={},upperdir={},workdir={}",
                lower.display(),
                upper.display(),
                work.display()
            );
            let ok = |command: &mut Command| {
                command
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success())
            };
            // The mount has to be visible in the caller's namespace. FUSE supplies
            // this for ordinary users; kernel OverlayFS also works in a mapped namespace.
            if ok(Command::new("mount")
                .args(["-i", "-t", "overlay", "overlay", "-o"])
                .arg(format!("userxattr,{opts}"))
                .arg(dst))
            {
                return Ok(Some(CowMethod::LinuxOverlay));
            }
            if ok(Command::new("fuse-overlayfs").arg("-o").arg(&opts).arg(dst)) {
                return Ok(Some(CowMethod::LinuxFuseOverlay));
            }
            Ok(None)
        })();
        if let Ok(Some(method)) = result {
            return Ok(Some((method, layers)));
        }
        // A failed mount leaves an empty mount point. Never recursively delete the view.
        if result.is_ok() {
            fs::remove_dir(dst)?;
        }
        remove_tree(&layers)?;
        result.map(|_| None)
    }

    pub(super) fn unmount(path: &Path, layers: &Path, method: CowMethod) -> Result<()> {
        // A disconnected FUSE mount can fail stat(), so consult mountinfo first.
        let mounts = mounts_under(path)?;
        if !mounts.is_empty() {
            if mounts.as_slice() != [Some(method)] {
                bail!("unexpected mount at or below {}", path.display());
            }
            let status = match method {
                CowMethod::LinuxFuseOverlay => Command::new("fusermount3")
                    .args(["-u", "--"])
                    .arg(path)
                    .status(),
                _ => Command::new("umount").arg("--").arg(path).status(),
            }?;
            if !status.success() {
                bail!("cannot unmount {} ({status})", path.display());
            }
        }
        if path.exists() {
            fs::remove_dir(path)?;
        }
        if has_mount(layers)? {
            bail!(
                "unexpected mount in overlay backing directory {}",
                layers.display()
            );
        }
        let work = layers.join("work/work");
        if fs::symlink_metadata(&work).is_ok_and(|m| m.is_dir()) {
            fs::set_permissions(&work, fs::Permissions::from_mode(0o700))?;
        }
        remove_tree(layers)
    }

    pub(crate) fn recover(base: &Path) -> Result<()> {
        let branches = base.join("branches");
        let overlays = branches.join(".overlay");
        if overlays.is_dir() {
            for item in fs::read_dir(&overlays)? {
                let item = item?;
                let name = item.file_name();
                let Some((group, suffix)) = name.to_str().and_then(|n| n.rsplit_once("-b")) else {
                    continue;
                };
                if crate::store::validate_group_id(group).is_err()
                    || suffix.parse::<usize>().is_err()
                    || !item.file_type()?.is_dir()
                {
                    continue;
                }
                let view = branches.join(name);
                let mounts = mounts_under(&view)?;
                if let [Some(method)] = mounts.as_slice() {
                    unmount(&view, &item.path(), *method)?;
                } else if mounts.is_empty() && !has_mount(&item.path())? {
                    let work = item.path().join("work/work");
                    if fs::symlink_metadata(&work).is_ok_and(|m| m.is_dir()) {
                        fs::set_permissions(work, fs::Permissions::from_mode(0o700))?;
                    }
                }
            }
        }
        if has_mount(base)? {
            bail!("cannot reset store with live mounts: {}", base.display());
        }
        Ok(())
    }

    pub(crate) fn has_mount(root: &Path) -> Result<bool> {
        Ok(!mounts_under(root)?.is_empty())
    }

    // Some identifies an exact overlay mount. A nested or foreign mount is reported as None.
    fn mounts_under(root: &Path) -> Result<Vec<Option<CowMethod>>> {
        // /proc escapes whitespace and backslashes in each mountpoint field as octal.
        let mut prefix = Vec::new();
        for &c in root.as_os_str().as_bytes() {
            match c {
                b' ' | b'\t' | b'\n' | b'\\' => prefix.extend(format!("\\{c:03o}").bytes()),
                _ => prefix.push(c),
            }
        }
        let table = fs::read("/proc/self/mountinfo")?;
        let mut mounts = Vec::new();
        for line in table.split(|&b| b == b'\n') {
            let mut fields = line.split(|&b| b == b' ');
            let Some(mount) = fields.nth(4) else { continue };
            if mount == prefix {
                let kind = if fields.any(|f| f == b"-") {
                    fields.next()
                } else {
                    None
                };
                mounts.push(match kind {
                    Some(b"overlay") => Some(CowMethod::LinuxOverlay),
                    Some(b"fuse.fuse-overlayfs" | b"fuse-overlayfs") => {
                        Some(CowMethod::LinuxFuseOverlay)
                    }
                    _ => None,
                });
            } else if mount
                .strip_prefix(&prefix[..])
                .is_some_and(|s| s.starts_with(b"/"))
            {
                mounts.push(None);
            }
        }
        Ok(mounts)
    }
}
