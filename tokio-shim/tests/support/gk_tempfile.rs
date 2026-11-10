//! gk: stand-in for the `tempfile` crate (not a dev-dependency of the shim): `tempdir`, `TempDir`,
//! `Builder::new().prefix(..).tempdir()`. Included as `#[path = "support/gk_tempfile.rs"] mod tempfile;`
//! so that the upstream test bodies keep saying `tempfile::tempdir()`.
#![allow(dead_code)]

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
pub struct Builder {
    prefix: String,
}

impl Builder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn prefix(&mut self, p: &str) -> &mut Self {
        self.prefix = p.to_string();
        self
    }

    pub fn tempdir(&self) -> io::Result<TempDir> {
        static N: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "{}gk-tmp-{}-{}",
            self.prefix,
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path)?;
        Ok(TempDir(path))
    }
}

pub fn tempdir() -> io::Result<TempDir> {
    Builder::new().tempdir()
}
