//! The smallest file system interface the log needs, and its real implementation.
//!
//! The simulator supplies its own implementation that can lose unsynced bytes and
//! tear writes when a node crashes.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Named files in one directory.
pub trait Fs {
    /// Whole contents, or `None` if the file does not exist.
    fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>>;
    /// Append to the end, creating the file if needed. Not durable until [`Fs::sync`].
    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()>;
    /// Make everything in `name` durable, including bytes that an earlier process appended and
    /// that were still only in the operating system's cache. A missing file is not an error.
    fn sync(&mut self, name: &str) -> io::Result<()>;
    /// Shorten the file to `len` bytes, durably.
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()>;
    /// Replace the whole file with `data`. All or nothing, and durable on return.
    fn write_atomic(&mut self, name: &str, data: &[u8]) -> io::Result<()>;
}

/// [`Fs`] on a real directory.
#[derive(Debug)]
pub struct DirFs {
    dir: PathBuf,
    handles: HashMap<String, File>,
    dir_dirty: bool,
}

impl DirFs {
    /// Open (and create if missing) a data directory. Every directory that had to be created is
    /// made durable together with its parent, so a power cut shortly after the first start cannot
    /// lose the directory and everything acknowledged inside it.
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<DirFs> {
        let dir = dir.into();
        let missing: Vec<PathBuf> = dir
            .ancestors()
            .take_while(|p| !p.as_os_str().is_empty() && !p.exists())
            .map(Path::to_path_buf)
            .collect();
        fs::create_dir_all(&dir)?;
        for created in missing.iter().rev() {
            sync_dir_at(created)?;
            sync_dir_at(parent_or_cwd(created))?;
        }
        Ok(DirFs {
            dir,
            handles: HashMap::new(),
            dir_dirty: true,
        })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        sync_dir_at(&self.dir)
    }
}

impl Fs for DirFs {
    fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.path(name)) {
            Ok(v) => Ok(Some(v)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        if !self.handles.contains_key(name) {
            let path = self.path(name);
            let existed = path.exists();
            let f = OpenOptions::new().create(true).append(true).open(&path)?;
            self.dir_dirty |= !existed;
            self.handles.insert(name.to_owned(), f);
        }
        match self.handles.get_mut(name) {
            Some(f) => f.write_all(data),
            None => Err(io::Error::other("handle vanished")),
        }
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        if !self.handles.contains_key(name) {
            match OpenOptions::new().append(true).open(self.path(name)) {
                Ok(f) => {
                    self.handles.insert(name.to_owned(), f);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        if let Some(f) = self.handles.get(name) {
            f.sync_data()?;
        }
        if self.dir_dirty {
            self.sync_dir()?;
            self.dir_dirty = false;
        }
        Ok(())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        self.handles.remove(name);
        let f = OpenOptions::new().write(true).open(self.path(name))?;
        f.set_len(len)?;
        f.sync_all()
    }

    fn write_atomic(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.handles.remove(name);
        let tmp = self.path(&format!("{name}.tmp"));
        {
            let mut f = File::create(&tmp)?;
            f.write_all(data)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, self.path(name))?;
        self.sync_dir()
    }
}

fn sync_dir_at(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn parent_or_cwd(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}
