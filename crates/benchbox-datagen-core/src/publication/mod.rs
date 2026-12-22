mod delta;
mod iceberg;
mod journal;
mod manifest;
mod receipts;

use std::collections::BTreeSet;
use std::fmt::Write;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use self::journal::Journal;
use crate::{Error, layout::digest, stage};

struct Commit<'a> {
    contract: &'a Value,
    files: &'a [Value],
    removed: &'a [Value],
    root_uri: &'a str,
    uuid: &'a str,
    version: i64,
    timestamp_ms: i64,
    token: &'a str,
}

fn io_error(error: impl std::fmt::Display) -> Error {
    Error::Write(error.to_string())
}

fn invalid(message: &str) -> Error {
    Error::InvalidLayout(message.to_owned())
}

fn require_directory(path: &Path) -> Result<(), Error> {
    if !path.symlink_metadata().map_err(io_error)?.is_dir() {
        return Err(invalid("expected a real directory, not a symlink"));
    }
    Ok(())
}

fn read_regular(path: &Path) -> Result<Vec<u8>, Error> {
    if !path.symlink_metadata().map_err(io_error)?.is_file() {
        return Err(invalid("expected a regular metadata file"));
    }
    fs::read(path).map_err(io_error)
}

fn uri(root: &Path) -> Result<String, Error> {
    let raw = root
        .to_str()
        .ok_or_else(|| invalid("non UTF-8 table path"))?;
    #[cfg(windows)]
    let raw = raw.replace('\\', "/");
    let mut uri = String::from(if cfg!(windows) { "file:///" } else { "file://" });
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/:".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(&mut uri, "%{byte:02X}").unwrap();
        }
    }
    Ok(uri)
}

fn replace_set(
    replace: Option<&[i64]>,
    count: usize,
    version: i64,
) -> Result<Option<BTreeSet<i64>>, Error> {
    let Some(requested) = replace else {
        return Ok(None);
    };
    let chosen = requested.iter().copied().collect::<BTreeSet<_>>();
    if version < 0
        || chosen.is_empty()
        || chosen.len() != requested.len()
        || chosen.iter().any(|&n| n <= 0 || n as usize > count)
    {
        return Err(invalid(
            "replacement requires unique live file ordinals and an existing table",
        ));
    }
    Ok(Some(chosen))
}

fn assign_files(
    files: &mut [Value],
    old: &[Value],
    replace: Option<&BTreeSet<i64>>,
    version: i64,
) -> Result<Vec<Value>, Error> {
    if version > 0 && old.len() != files.len() {
        return Err(invalid("replacement file count changed"));
    }
    let mut removed = Vec::new();
    for (i, file) in files.iter_mut().enumerate() {
        if let Some(prior) = old.get(i) {
            if ["sha256", "bytes", "rows", "partition", "ordinal"]
                .iter()
                .any(|&key| prior[key] != file[key])
            {
                return Err(invalid("replacement does not match original generation"));
            }
            if replace.is_some_and(|set| !set.contains(&(i as i64 + 1))) {
                file.clone_from(prior);
                continue;
            }
            if file["path"] == prior["path"] {
                return Err(invalid("replacement requires a fresh immutable path"));
            }
            removed.push(prior.clone());
        }
        file["sequence"] = Value::from(version + 1);
    }
    Ok(removed)
}

fn verify_live(root: &Path, files: &[Value]) -> Result<(), Error> {
    for file in files {
        receipts::check_file(root, file)?;
    }
    Ok(())
}

fn result(journal: &Journal, state: &Value, cancel: &AtomicBool) -> Result<String, Error> {
    if cancel.load(Ordering::Relaxed) {
        return Err(Error::Cancelled);
    }
    journal.publish(state)?;
    let version = state["version"].as_i64().unwrap();
    Ok(json!({"version": version, "metadata_path": journal.metadata_path(version), "files": state["files"], "contract": state["contract"], "transaction":state["request"]}).to_string())
}

pub fn commit_table(
    root: &Path,
    receipts: &[String],
    expected_version: i64,
    replace: Option<&[i64]>,
    cancel: &AtomicBool,
) -> Result<String, Error> {
    if !(-1..i64::MAX - 1).contains(&expected_version) {
        return Err(invalid("invalid expected table version"));
    }
    stage::validate_destination(root)?;
    let root = &std::path::absolute(root).map_err(io_error)?;
    stage::validate_destination(root)?;
    let owner = stage::owner(root)?;
    let mut staged = receipts::collect(root, &owner, receipts)?;
    let iceberg = match staged.contract["format"].as_str() {
        Some("iceberg") => true,
        Some("delta") => false,
        _ => return Err(invalid("unsupported table format")),
    };
    let selected = replace_set(replace, staged.files.len(), expected_version)?;
    let request = digest(
        json!([expected_version, staged.identity, selected])
            .to_string()
            .as_bytes(),
    );
    let root_uri = uri(root)?;
    let journal = Journal::open(root, iceberg)?;
    let previous = journal.current(&owner, &root_uri)?;
    let version = expected_version + 1;
    let old = if let Some(state) = &previous {
        if state["contract"] != staged.contract {
            return Err(invalid(
                "generation contract differs from the published table",
            ));
        }
        let files = state["files"]
            .as_array()
            .ok_or_else(|| invalid("invalid publication state"))?;
        if state["request"] == request && state["version"] == version {
            verify_live(root, files)?;
            return result(&journal, state, cancel);
        }
        if state["version"] != expected_version
            || !journal
                .metadata_path(expected_version)
                .try_exists()
                .map_err(io_error)?
        {
            return Err(invalid(
                "stale version or incomplete publication; retry the original request",
            ));
        }
        files.as_slice()
    } else if expected_version == -1 {
        &[]
    } else {
        return Err(invalid("table has no committed version"));
    };
    let removed = assign_files(&mut staged.files, old, selected.as_ref(), version)?;
    verify_live(root, &staged.files)?;
    let uuid = format!(
        "{}-{}-{}-{}-{}",
        &owner[..8],
        &owner[8..12],
        &owner[12..16],
        &owner[16..20],
        &owner[20..]
    );
    let timestamp_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io_error)?
        .as_millis() as i64;
    let token = &request[..32];
    let commit = Commit {
        contract: &staged.contract,
        files: &staged.files,
        removed: &removed,
        root_uri: &root_uri,
        uuid: &uuid,
        version,
        timestamp_ms,
        token,
    };
    let documents = if iceberg {
        let prior = if previous.is_some() {
            Some(
                serde_json::from_slice(&read_regular(&journal.metadata_path(expected_version))?)
                    .map_err(io_error)?,
            )
        } else {
            None
        };
        let (metadata, manifest, list) = iceberg::encode(&commit, prior.as_ref())?;
        vec![manifest, list, metadata.to_string().into_bytes()]
    } else {
        vec![delta::encode(&commit)?]
    };
    if cancel.load(Ordering::Relaxed) {
        return Err(Error::Cancelled);
    }
    let state = journal.prepare(json!({"owner":owner,"version":version,"iceberg":iceberg,"root_uri":root_uri,"contract":staged.contract,"token":token,"request":request,"files":staged.files}), documents)?;
    result(&journal, &state, cancel)
}
