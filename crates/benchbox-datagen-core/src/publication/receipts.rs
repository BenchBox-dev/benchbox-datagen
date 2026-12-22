use std::collections::BTreeMap;
use std::path::Path;
use std::time::UNIX_EPOCH;

use serde_json::Value;

use super::{invalid, io_error, read_regular, require_directory};
use crate::{Error, layout::digest};

pub(super) struct Staged {
    pub contract: Value,
    pub files: Vec<Value>,
    pub identity: Vec<String>,
}

pub(super) fn data_name(name: &str) -> bool {
    name.strip_prefix("data-")
        .is_some_and(|s| s.len() == 24 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
}

pub(super) fn check_file(root: &Path, file: &Value) -> Result<(), Error> {
    let (directory, name) = file["path"]
        .as_str()
        .and_then(|path| path.split_once('/'))
        .ok_or_else(|| invalid("missing relative file path"))?;
    let ordinal = file["ordinal"]
        .as_u64()
        .ok_or_else(|| invalid("missing file ordinal"))?;
    if !data_name(directory) || name != format!("part-{ordinal:08}.parquet") || file["name"] != name
    {
        return Err(invalid("invalid relative file path"));
    }
    let dir = root.join(directory);
    require_directory(&dir)?;
    let attrs = dir.join(name).symlink_metadata().map_err(io_error)?;
    let modified = attrs
        .modified()
        .map_err(io_error)?
        .duration_since(UNIX_EPOCH)
        .map_err(io_error)?;
    if !attrs.is_file()
        || file["bytes"] != attrs.len()
        || file["modified_ns"].as_u64().map(u128::from) != Some(modified.as_nanos())
    {
        return Err(invalid("stale or invalid staged data file"));
    }
    Ok(())
}

fn verify(root: &Path, owner: &str, text: &str) -> Result<(Value, String), Error> {
    let receipt: Value = serde_json::from_str(text).map_err(|_| invalid("invalid receipt JSON"))?;
    let directory = receipt["directory"]
        .as_str()
        .filter(|s| data_name(s))
        .ok_or_else(|| invalid("invalid receipt directory"))?;
    if receipt["owner"] != owner
        || receipt["contract"]["version"] != 1
        || receipt["contract"]["writer"] != env!("CARGO_PKG_VERSION")
    {
        return Err(invalid("foreign or incompatible receipt"));
    }
    let dir = root.join(directory);
    require_directory(&dir)?;
    let hash = digest(text.as_bytes());
    if read_regular(&dir.join(".receipt-sha256"))? != hash.as_bytes()
        || read_regular(&dir.join("receipt.json"))? != text.as_bytes()
    {
        return Err(invalid("receipt does not match the staged generation"));
    }
    Ok((receipt, hash))
}

pub(super) fn collect(root: &Path, owner: &str, receipts: &[String]) -> Result<Staged, Error> {
    let mut by_part = BTreeMap::new();
    for text in receipts {
        let (receipt, hash) = verify(root, owner, text)?;
        let part = match &receipt["part"] {
            Value::Null => 0,
            value => value
                .as_u64()
                .filter(|p| *p > 0)
                .ok_or_else(|| invalid("invalid part number"))?,
        };
        if by_part.insert(part, (receipt, hash)).is_some() {
            return Err(invalid("duplicate part receipt"));
        }
    }
    let (&first, (initial, _)) = by_part
        .first_key_value()
        .ok_or_else(|| invalid("at least one receipt is required"))?;
    let contract = initial["contract"].clone();
    let parts = contract["parts"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid("invalid part count"))?;
    let ordered = contract["ordered"] == true;
    if first == 0 && by_part.len() != 1
        || first != 0
            && (ordered
                || by_part.len() as u64 != parts
                || by_part.last_key_value().unwrap().0 != &parts)
    {
        return Err(invalid(
            "provide one coordinated receipt or a complete independent set",
        ));
    }
    let mut files = Vec::new();
    let mut identity = Vec::with_capacity(by_part.len());
    for (part, (mut receipt, hash)) in by_part {
        if receipt["contract"] != contract {
            return Err(invalid("mixed generation contracts"));
        }
        identity.push(hash);
        let mut items = receipt["files"].take();
        let items = items
            .as_array_mut()
            .ok_or_else(|| invalid("missing receipt files"))?;
        let expected = if contract["whole_table"] == true {
            u64::from(part <= 1)
        } else if part == 0 {
            parts
        } else {
            1
        };
        if receipt["count"] != items.len() || (!ordered && items.len() as u64 != expected) {
            return Err(invalid("missing or extra staged files"));
        }
        for mut file in items.drain(..) {
            let ordinal = files.len() as u64 + 1;
            if file["ordinal"] != ordinal
                || file["name"] != format!("part-{ordinal:08}.parquet")
                || file["metrics"]["rows"] != file["rows"]
            {
                return Err(invalid("invalid file ordinal, name or row count"));
            }
            file["path"] = Value::String(format!(
                "{}/part-{ordinal:08}.parquet",
                receipt["directory"].as_str().unwrap()
            ));
            files.push(file);
        }
    }
    Ok(Staged {
        contract,
        files,
        identity,
    })
}
