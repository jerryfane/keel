//! Never canonicalize and then reopen a guest pathname. Each lookup is a
//! single component under a pinned directory FD, including recursive copies.
use super::{io, require, Path};
use rustix::fs::{openat, Dir, Mode, OFlags};
use std::{
    ffi::OsStr,
    fs::{self, File},
    io::Read,
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, PermissionsExt},
    },
};

pub(super) fn valid(path: &str) -> bool {
    path.len() <= 256
        && path.split('/').all(|c| {
            !matches!(c, "" | "." | "..")
                && c.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}
fn child(dir: &File, name: &OsStr) -> io::Result<File> {
    let fd = openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOCTTY,
        Mode::empty(),
    )?;
    let file = File::from(fd);
    require(file.metadata()?.dev() == dir.metadata()?.dev())?;
    Ok(file)
}
pub(super) fn directory(root: &Path, path: &str) -> io::Result<File> {
    require(valid(path))?;
    let mut dir = File::open(root)?;
    for component in path.split('/') {
        dir = child(&dir, OsStr::new(component))?;
        require(dir.metadata()?.is_dir())?;
    }
    Ok(dir)
}

struct Budget {
    entries: usize,
    bytes: u64,
}
impl Budget {
    fn copy(&mut self, dir: File, dst: &Path, depth: usize) -> io::Result<()> {
        require(depth < 32)?;
        fs::create_dir(dst)?;
        fs::set_permissions(dst, fs::Permissions::from_mode(0o755))?;
        for entry in Dir::read_from(&dir)? {
            let entry = entry?;
            let name = OsStr::from_bytes(entry.file_name().to_bytes());
            if name == "." || name == ".." {
                continue;
            }
            require(self.entries > 0)?;
            self.entries -= 1;
            let src = child(&dir, name)?;
            let meta = src.metadata()?;
            let path = dst.join(name);
            if meta.is_dir() {
                self.copy(src, &path, depth + 1)?;
            } else {
                require(meta.is_file() && meta.nlink() == 1 && meta.len() <= self.bytes)?;
                let mut out = File::create_new(&path)?;
                let n = io::copy(&mut src.take(meta.len() + 1), &mut out)?;
                require(n == meta.len())?;
                self.bytes -= n;
                out.set_permissions(fs::Permissions::from_mode(if meta.mode() & 0o111 != 0 {
                    0o555
                } else {
                    0o444
                }))?;
            }
        }
        fs::set_permissions(dst, fs::Permissions::from_mode(0o755))
    }
}

pub(super) fn copy(dir: File, dst: &Path) -> io::Result<()> {
    Budget {
        entries: 8192,
        bytes: 512_000_000,
    }
    .copy(dir, dst, 0)
}
