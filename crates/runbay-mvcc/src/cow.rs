use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Component, Path, PathBuf};
use walkdir::WalkDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CowMethod {
    ApfsClonefileSyscall,
    ApfsCpC,
    LinuxFicloneIoctl,
    LinuxCpReflink,
    #[serde(rename = "linux_overlayfs")]
    LinuxOverlay,
    #[serde(rename = "linux_fuse_overlayfs")]
    LinuxFuseOverlay,
    FullCopyFallback,
}

impl CowMethod {
    pub fn as_str(&self) -> &'static str {
        match self {
            CowMethod::ApfsClonefileSyscall => "apfs_clonefile_syscall",
            CowMethod::ApfsCpC => "apfs_cp_c",
            CowMethod::LinuxFicloneIoctl => "linux_ficlone_ioctl",
            CowMethod::LinuxCpReflink => "linux_cp_reflink",
            CowMethod::LinuxOverlay => "linux_overlayfs",
            CowMethod::LinuxFuseOverlay => "linux_fuse_overlayfs",
            CowMethod::FullCopyFallback => "full_copy_fallback",
        }
    }
}

#[cfg(target_os = "macos")]
extern "C" {
    fn clonefile(src: *const libc::c_char, dst: *const libc::c_char, flags: u32) -> libc::c_int;
}

#[cfg(target_os = "macos")]
fn try_apfs_clonefile(src: &Path, dst: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let Ok(c_src) = CString::new(src.as_os_str().as_bytes()) else {
        return false;
    };
    let Ok(c_dst) = CString::new(dst.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: both pointers are valid NUL-terminated C strings passed to macOS clonefile(2).
    let rc = unsafe { clonefile(c_src.as_ptr(), c_dst.as_ptr(), 0) };
    rc == 0
}

#[cfg(not(target_os = "macos"))]
fn try_apfs_clonefile(_src: &Path, _dst: &Path) -> bool {
    false
}

/// Clone file extents with FICLONE. Building the directory tree still visits every entry.
#[cfg(target_os = "linux")]
fn try_linux_ficlone_tree(src: &Path, dst: &Path) -> bool {
    use std::os::unix::io::AsRawFd;
    const FICLONE: libc::c_ulong = 0x4004_9409;
    let result = copy_tree_with(src, dst, |source, target| {
        let source = fs::File::open(source)?;
        let target = fs::File::create(target)?;
        // SAFETY: both FDs remain valid for the duration of the ioctl.
        if unsafe { libc::ioctl(target.as_raw_fd(), FICLONE, source.as_raw_fd()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        target.set_permissions(source.metadata()?.permissions())?;
        Ok(())
    });
    if result.is_err() {
        let _ = crate::branch::remove_tree(dst);
    }
    result.is_ok()
}

#[cfg(not(target_os = "linux"))]
fn try_linux_ficlone_tree(_src: &Path, _dst: &Path) -> bool {
    false
}

/// Normalize a relative workspace path into canonical forward-slash form (e.g. `./docs/a.md` -> `docs/a.md`).
/// Rejects empty paths, NUL bytes, absolute paths, and `..` traversal.
pub fn normalize_rel_path(rel: &str) -> Result<String> {
    if rel.is_empty() || rel.contains('\0') {
        bail!("PATH_ESCAPE: empty or NUL-containing path");
    }
    let slash_norm = rel.replace('\\', "/");
    let rel_path = Path::new(&slash_norm);
    if rel_path.is_absolute() {
        bail!("PATH_ESCAPE: absolute path not allowed: {rel}");
    }
    let mut parts: Vec<String> = Vec::new();
    for comp in rel_path.components() {
        match comp {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("PATH_ESCAPE: illegal path component in {rel}");
            }
            Component::CurDir => {}
            Component::Normal(s) => {
                let s_str = s.to_string_lossy();
                if !s_str.is_empty() {
                    parts.push(s_str.into_owned());
                }
            }
        }
    }
    if parts.is_empty() {
        bail!("PATH_ESCAPE: path resolves to workspace root: {rel}");
    }
    Ok(parts.join("/"))
}

/// Unified index eligibility rule shared by `rebuild_all` and `refresh_incremental`:
/// must be a non-hidden `.md` file (no path component starting with `.`).
pub fn is_indexable_markdown(canonical_rel: &str) -> bool {
    if !canonical_rel.ends_with(".md") {
        return false;
    }
    !canonical_rel
        .split('/')
        .any(|seg| seg.is_empty() || seg.starts_with('.'))
}

/// Recursively copy a directory tree (used as fallback and for full-copy baseline measurements).
pub fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    crate::branch::remove_tree(dst)?;
    copy_tree_with(src, dst, |source, target| {
        fs::copy(source, target)?;
        Ok(())
    })
}

fn copy_tree_with(
    src: &Path,
    dst: &Path,
    copy_file: impl Fn(&Path, &Path) -> Result<()>,
) -> Result<()> {
    let mut dir_modes = Vec::new();
    for entry in WalkDir::new(src).follow_links(false) {
        let entry = entry?;
        let target = dst.join(entry.path().strip_prefix(src)?);
        let ft = entry.file_type();
        if ft.is_dir() {
            fs::create_dir_all(&target)?;
            dir_modes.push((target, entry.metadata()?.permissions()));
        } else if ft.is_file() {
            copy_file(entry.path(), &target)?;
        } else if ft.is_symlink() {
            std::os::unix::fs::symlink(fs::read_link(entry.path())?, target)?;
        }
    }
    // Apply a read-only directory's mode only after its children have been created.
    for (dir, mode) in dir_modes.into_iter().rev() {
        fs::set_permissions(dir, mode)?;
    }
    Ok(())
}

/// Clone a directory tree using APFS `clonefile(2)` on macOS or `FICLONE` ioctl on Linux,
/// falling back gracefully to OS reflink `cp` or recursive copy.
pub fn cow_clone_tree(src: &Path, dst: &Path) -> Result<CowMethod> {
    if dst.exists() {
        crate::branch::remove_tree(dst)
            .with_context(|| format!("failed to clear existing clone target {}", dst.display()))?;
    }
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }

    if try_apfs_clonefile(src, dst) {
        return Ok(CowMethod::ApfsClonefileSyscall);
    }

    #[cfg(target_os = "macos")]
    {
        let status = std::process::Command::new("/bin/cp")
            .arg("-cR")
            .arg(src)
            .arg(dst)
            .status();
        if let Ok(st) = status {
            if st.success() {
                return Ok(CowMethod::ApfsCpC);
            }
        }
    }

    if try_linux_ficlone_tree(src, dst) {
        return Ok(CowMethod::LinuxFicloneIoctl);
    }

    #[cfg(target_os = "linux")]
    {
        if crate::branch::linux::overlay_candidate(src) {
            // FICLONE already failed. GNU cp would repeat the same failing ioctl for every file.
            copy_dir_recursive(src, dst)?;
            return Ok(CowMethod::FullCopyFallback);
        }
        let status = std::process::Command::new("cp")
            .args(["-a", "--reflink=always"])
            .arg(src)
            .arg(dst)
            .status();
        if let Ok(st) = status {
            if st.success() {
                return Ok(CowMethod::LinuxCpReflink);
            }
        }
    }

    copy_dir_recursive(src, dst)?;
    Ok(CowMethod::FullCopyFallback)
}

/// Canonical path containment check under `root`.
/// Blocks NUL bytes, absolute paths, `..` traversal, sibling prefix spoofing, and external symlinks.
pub fn safe_resolve_under_root(root: &Path, rel: &str) -> Result<PathBuf> {
    let canonical_rel = normalize_rel_path(rel)?;
    let root_real = fs::canonicalize(root)
        .with_context(|| format!("failed to canonicalize root {}", root.display()))?;

    let mut cur = root_real.clone();
    let components: Vec<&str> = canonical_rel.split('/').collect();

    for (idx, part) in components.iter().enumerate() {
        cur.push(part);
        if let Ok(meta) = fs::symlink_metadata(&cur) {
            if meta.file_type().is_symlink() {
                let resolved = fs::canonicalize(&cur).with_context(|| {
                    format!("PATH_ESCAPE: broken or escaping symlink {}", cur.display())
                })?;
                if !resolved.starts_with(&root_real) {
                    bail!(
                        "PATH_ESCAPE: symlink escapes workspace root: {}",
                        cur.display()
                    );
                }
                cur = resolved;
            } else if idx + 1 < components.len() {
                let resolved = fs::canonicalize(&cur)?;
                if !resolved.starts_with(&root_real) {
                    bail!(
                        "PATH_ESCAPE: directory escapes workspace root: {}",
                        cur.display()
                    );
                }
            }
        }
    }

    if !cur.starts_with(&root_real) {
        bail!("PATH_ESCAPE: resolved path outside root: {}", cur.display());
    }
    Ok(cur)
}
