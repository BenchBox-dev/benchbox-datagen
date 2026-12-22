use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::{Error, invalid, io_error, read_regular, require_directory};
use crate::layout::digest;

fn directory(path: &Path) -> Result<(), Error> {
    if let Err(err) = fs::create_dir(path)
        && err.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(io_error(err));
    }
    require_directory(path)
}

fn sync_directory(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(io_error)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn write_file(path: &Path, data: &[u8]) -> Result<(), Error> {
    let mut file = File::create_new(path).map_err(io_error)?;
    file.write_all(data).map_err(io_error)?;
    file.sync_all().map_err(io_error)
}

pub(super) struct Journal {
    dir: PathBuf,
    target: PathBuf,
    iceberg: bool,
    _lock: File,
}

fn entries(path: &Path) -> Result<BTreeSet<String>, Error> {
    fs::read_dir(path)
        .map_err(io_error)?
        .map(|entry| {
            entry
                .map_err(io_error)?
                .file_name()
                .into_string()
                .map_err(|_| invalid("unexpected non-UTF8 directory entry"))
        })
        .collect()
}

impl Journal {
    pub fn open(root: &Path, iceberg: bool) -> Result<Self, Error> {
        let target = if iceberg { "metadata" } else { "_delta_log" };
        let dir = root.join(".benchbox-commits");
        directory(&dir)?;
        let lock_path = dir.join("lock");
        if lock_path
            .symlink_metadata()
            .is_ok_and(|m| !m.is_file() || m.len() != 0)
        {
            return Err(invalid("invalid publication lock"));
        }
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(io_error)?;
        fs4::FileExt::lock(&lock).map_err(io_error)?;
        for name in entries(root)? {
            if !matches!(name.as_str(), ".benchbox-owner" | ".benchbox-commits")
                && name != target
                && !super::receipts::data_name(&name)
            {
                return Err(invalid("unrecognized file or table format in destination"));
            }
        }
        Ok(Self {
            dir,
            target: root.join(target),
            iceberg,
            _lock: lock,
        })
    }

    pub fn metadata_path(&self, version: i64) -> PathBuf {
        self.target.join(if self.iceberg {
            format!("v{}.metadata.json", version + 1)
        } else {
            format!("{version:020}.json")
        })
    }

    fn paths(&self, version: i64, transaction: &str) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if self.iceberg {
            paths.push(self.target.join(format!("{transaction}.avro")));
            paths.push(self.target.join(format!("snap-{transaction}.avro")));
        }
        paths.push(self.metadata_path(version));
        paths
    }

    pub fn current(&self, owner: &str, uri: &str) -> Result<Option<Value>, Error> {
        let mut versions = entries(&self.dir)?;
        versions.retain(|name| name != "lock" && !name.starts_with(".pending-"));
        let mut visible = match self.target.symlink_metadata() {
            Ok(m) if m.is_dir() => entries(&self.target)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeSet::new(),
            _ => return Err(invalid("invalid metadata directory")),
        };
        let mut current = None;
        for index in 0..versions.len() {
            let version = index as i64;
            let dir = self.dir.join(index.to_string());
            require_directory(&dir)?;
            let bytes = read_regular(&dir.join("state.json"))?;
            if read_regular(&dir.join("sha256"))? != digest(&bytes).as_bytes() {
                return Err(invalid("damaged publication journal"));
            }
            let state: Value = serde_json::from_slice(&bytes).map_err(io_error)?;
            let token = state["token"]
                .as_str()
                .filter(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit()))
                .ok_or_else(|| invalid("invalid publication token"))?;
            if state["owner"] != owner
                || state["root_uri"] != uri
                || state["version"] != version
                || state["iceberg"] != self.iceberg
            {
                return Err(invalid("foreign table state or moved table"));
            }
            let paths = self.paths(version, token);
            let mut missing = false;
            for path in paths {
                let name = path.file_name().unwrap().to_str().unwrap();
                if visible.remove(name) {
                    if missing || state["hashes"][name] != digest(&read_regular(&path)?) {
                        return Err(invalid("published table metadata is corrupt or incomplete"));
                    }
                } else if index + 1 == versions.len() {
                    missing = true;
                } else {
                    return Err(invalid("missing historical metadata"));
                }
            }
            current = Some(state);
        }
        if !visible.is_empty() {
            return Err(invalid("foreign table metadata or version collision"));
        }
        Ok(current)
    }

    pub fn prepare(&self, mut state: Value, documents: Vec<Vec<u8>>) -> Result<Value, Error> {
        let version = state["version"].as_i64().unwrap();
        let pending = tempfile::Builder::new()
            .prefix(".pending-")
            .tempdir_in(&self.dir)
            .map_err(io_error)?;
        let paths = self.paths(version, state["token"].as_str().unwrap());
        let mut hashes = json!({});
        for (path, data) in paths.iter().zip(documents) {
            let name = path.file_name().unwrap().to_str().unwrap();
            write_file(&pending.path().join(name), &data)?;
            hashes[name] = Value::String(digest(&data));
        }
        state["hashes"] = hashes;
        let bytes = state.to_string();
        write_file(&pending.path().join("state.json"), bytes.as_bytes())?;
        write_file(
            &pending.path().join("sha256"),
            digest(bytes.as_bytes()).as_bytes(),
        )?;
        sync_directory(pending.path())?;
        fs::rename(pending.path(), self.dir.join(version.to_string())).map_err(io_error)?;
        let _ = pending.keep();
        sync_directory(&self.dir)?;
        Ok(state)
    }

    pub fn publish(&self, state: &Value) -> Result<(), Error> {
        let version = state["version"].as_i64().unwrap();
        let dir = self.dir.join(version.to_string());
        directory(&self.target)?;
        for path in self.paths(version, state["token"].as_str().unwrap()) {
            let name = path.file_name().unwrap().to_str().unwrap();
            if !path.try_exists().map_err(io_error)? {
                let source = dir.join(name);
                if state["hashes"][name] != digest(&read_regular(&source)?) {
                    return Err(invalid("corrupt prepared metadata"));
                }
                fs::hard_link(&source, &path).map_err(io_error)?;
                sync_directory(&self.target)?;
            } else if state["hashes"][name] != digest(&read_regular(&path)?) {
                return Err(invalid("conflicting table metadata"));
            }
        }
        sync_directory(self.target.parent().unwrap())
    }
}
