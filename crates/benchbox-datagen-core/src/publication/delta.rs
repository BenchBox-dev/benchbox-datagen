use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;

use serde_json::{Map, Number, Value, json};

use super::Commit;
use crate::Error;

const MAX_DEPTH: usize = 32;
const MAX_STRING_BOUND: usize = 256;
const MAX_DECIMAL_BOUND_DIGITS: usize = 15;
const MAX_DECIMAL_PRECISION: u32 = 38;

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidLayout(message.into())
}

fn field_error(what: &str) -> Error {
    invalid(format!("malformed Delta commit input: {what}"))
}

pub(super) fn encode(commit: &Commit<'_>) -> Result<Vec<u8>, Error> {
    if commit.version < 0 || commit.timestamp_ms < 0 {
        return Err(field_error("negative version or timestamp"));
    }
    if !is_uuid(commit.uuid) {
        return Err(field_error("table UUID"));
    }
    if commit.token.len() != 32 || !commit.token.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(field_error("transaction token"));
    }
    if commit.contract.get("format").and_then(Value::as_str) != Some("delta") {
        return Err(invalid("contract is not a Delta table contract"));
    }
    let schema = commit
        .contract
        .get("schema")
        .filter(|schema| schema.get("type").and_then(Value::as_str) == Some("struct"))
        .ok_or_else(|| field_error("contract schema"))?;
    let fields = schema
        .get("fields")
        .ok_or_else(|| field_error("contract schema fields"))?;
    let ntz = check_fields(fields, 0)?;
    let partitions = partition_columns(commit.contract, fields)?;

    let mut live = HashSet::new();
    let mut adds = Vec::new();
    for file in commit.files {
        let (path, add) = add_action(file, fields, &partitions, commit)?;
        if !live.insert(path) {
            return Err(invalid("duplicate data file path in the live set"));
        }
        if let Some(add) = add {
            adds.push(add);
        }
    }
    let mut dropped = HashSet::new();
    let mut removes = Vec::with_capacity(commit.removed.len());
    for file in commit.removed {
        let path = file
            .get("path")
            .and_then(Value::as_str)
            .filter(|path| valid_path(path))
            .ok_or_else(|| field_error("removed file path"))?;
        if live.contains(path) || !dropped.insert(path) {
            return Err(invalid("removed file is live or removed twice"));
        }
        removes.push(json!({"remove": {
            "path": path,
            "deletionTimestamp": commit.timestamp_ms,
            "dataChange": true,
        }}));
    }
    if commit.version == 0 && !removes.is_empty() {
        return Err(invalid("the first Delta version cannot remove files"));
    }

    let mode = match (commit.version, removes.is_empty()) {
        (0, _) => "ErrorIfExists",
        (_, true) => "Append",
        (_, false) => "Overwrite",
    };
    let mut lines = vec![json!({"commitInfo": {
        "timestamp": commit.timestamp_ms,
        "operation": "WRITE",
        "operationParameters": {"mode": mode},
        "engineInfo": concat!("benchbox-datagen/", env!("CARGO_PKG_VERSION")),
        "txnId": commit.token,
    }})];
    if commit.version == 0 {
        lines.push(if ntz {
            json!({"protocol": {
                "minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": ["timestampNtz"], "writerFeatures": ["timestampNtz"],
            }})
        } else {
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
        });
        lines.push(json!({"metaData": {
            "id": commit.uuid,
            "format": {"provider": "parquet", "options": {}},
            "schemaString": serde_json::to_string(schema).map_err(|e| Error::Encode(e.to_string()))?,
            "partitionColumns": partitions.iter().map(|p| p.name).collect::<Vec<_>>(),
            "configuration": {},
            "createdTime": commit.timestamp_ms,
        }}));
    }
    lines.extend(removes);
    lines.extend(adds);

    let mut out = Vec::new();
    for line in &lines {
        serde_json::to_writer(&mut out, line).map_err(|e| Error::Encode(e.to_string()))?;
        out.push(b'\n');
    }
    Ok(out)
}

fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

fn valid_path(path: &str) -> bool {
    let Some((dir, file)) = path.split_once('/') else {
        return false;
    };
    let dir_ok = dir
        .strip_prefix("data-")
        .is_some_and(|tail| !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_alphanumeric()));
    let file_ok = file
        .strip_prefix("part-")
        .and_then(|tail| tail.strip_suffix(".parquet"))
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()));
    dir_ok && file_ok
}

fn parse_decimal(name: &str) -> Option<(u32, u32)> {
    let inner = name.strip_prefix("decimal(")?.strip_suffix(')')?;
    let (precision, scale) = inner.split_once(',')?;
    let digits = |text: &str| {
        (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
            .then(|| text.parse::<u32>().ok())
            .flatten()
    };
    let (precision, scale) = (digits(precision)?, digits(scale)?);
    ((1..=MAX_DECIMAL_PRECISION).contains(&precision) && scale <= precision)
        .then_some((precision, scale))
}

fn check_type(ty: &Value, depth: usize) -> Result<bool, Error> {
    if depth > MAX_DEPTH {
        return Err(invalid("Delta schema nesting is too deep"));
    }
    match ty {
        Value::String(name) => match name.as_str() {
            "timestamp_ntz" => Ok(true),
            "string" | "long" | "integer" | "short" | "byte" | "float" | "double" | "boolean"
            | "binary" | "date" | "timestamp" => Ok(false),
            other if parse_decimal(other).is_some() => Ok(false),
            other => Err(invalid(format!("unsupported Delta type {other:?}"))),
        },
        Value::Object(object) => match object.get("type").and_then(Value::as_str) {
            Some("struct") => check_fields(
                object
                    .get("fields")
                    .ok_or_else(|| field_error("struct fields"))?,
                depth + 1,
            ),
            Some("array") => {
                require_bool(object, "containsNull")?;
                check_type(
                    object
                        .get("elementType")
                        .ok_or_else(|| field_error("array element"))?,
                    depth + 1,
                )
            }
            Some("map") => {
                require_bool(object, "valueContainsNull")?;
                let key = check_type(
                    object
                        .get("keyType")
                        .ok_or_else(|| field_error("map key"))?,
                    depth + 1,
                )?;
                let value = check_type(
                    object
                        .get("valueType")
                        .ok_or_else(|| field_error("map value"))?,
                    depth + 1,
                )?;
                Ok(key || value)
            }
            _ => Err(invalid("unsupported complex Delta type")),
        },
        _ => Err(invalid("malformed Delta type")),
    }
}

fn require_bool(object: &Map<String, Value>, key: &str) -> Result<bool, Error> {
    object
        .get(key)
        .and_then(Value::as_bool)
        .ok_or_else(|| field_error(key))
}

fn check_fields(fields: &Value, depth: usize) -> Result<bool, Error> {
    let fields = fields
        .as_array()
        .filter(|fields| !fields.is_empty())
        .ok_or_else(|| invalid("a Delta struct needs at least one field"))?;
    let mut names = HashSet::new();
    let mut ntz = false;
    for field in fields {
        let object = field.as_object().ok_or_else(|| field_error("field"))?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| field_error("field name"))?;
        require_bool(object, "nullable")?;
        if !names.insert(name.to_lowercase()) {
            return Err(invalid(format!("duplicate Delta column name {name:?}")));
        }
        ntz |= check_type(
            object
                .get("type")
                .ok_or_else(|| field_error("field type"))?,
            depth,
        )?;
    }
    Ok(ntz)
}

struct Partition<'a> {
    name: &'a str,
    ty: &'a str,
}

fn partition_columns<'a>(
    contract: &'a Value,
    fields: &'a Value,
) -> Result<Vec<Partition<'a>>, Error> {
    let keys = match contract.get("layout") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(layout) => match layout.get("partition_by") {
            None | Some(Value::Null) => return Ok(Vec::new()),
            Some(keys) => keys.as_array().ok_or_else(|| field_error("partition_by"))?,
        },
    };
    let columns = fields.as_array().expect("checked schema fields");
    let mut out: Vec<Partition<'a>> = Vec::with_capacity(keys.len());
    for key in keys {
        let (column, transform) = (
            key.get("column").and_then(Value::as_str),
            key.get("transform").and_then(Value::as_str),
        );
        let (Some(column), Some("identity")) = (column, transform) else {
            return Err(invalid("Delta partitions must be identity columns"));
        };
        let ty = columns
            .iter()
            .find(|field| field.get("name").and_then(Value::as_str) == Some(column))
            .and_then(|field| field.get("type"))
            .and_then(Value::as_str)
            .filter(|ty| {
                matches!(
                    *ty,
                    "string"
                        | "long"
                        | "integer"
                        | "short"
                        | "byte"
                        | "boolean"
                        | "date"
                        | "timestamp"
                        | "timestamp_ntz"
                ) || parse_decimal(ty).is_some()
            })
            .ok_or_else(|| invalid(format!("partition column {column:?} is not a primitive")))?;
        if out.iter().any(|p| p.name == column) {
            return Err(invalid(format!("duplicate partition column {column:?}")));
        }
        out.push(Partition { name: column, ty });
    }
    if out.len() >= columns.len() {
        return Err(invalid("every column is a partition column"));
    }
    Ok(out)
}

fn all_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

fn valid_date(text: &str) -> bool {
    let b = text.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let (Ok(year), Ok(month), Ok(day)) = (
        text[..4].parse::<u32>(),
        text[5..7].parse::<u32>(),
        text[8..].parse::<u32>(),
    ) else {
        return false;
    };
    if !all_digits(&text[..4]) || !all_digits(&text[5..7]) || !all_digits(&text[8..]) {
        return false;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + u32::from(leap),
        _ => return false,
    };
    (1..=days).contains(&day)
}

fn valid_time(text: &str) -> bool {
    let (clock, fraction) = match text.split_once('.') {
        Some((clock, fraction)) => (clock, Some(fraction)),
        None => (text, None),
    };
    let b = clock.as_bytes();
    if b.len() != 8 || b[2] != b':' || b[5] != b':' {
        return false;
    }
    let part = |range: std::ops::Range<usize>, max: u32| {
        all_digits(&clock[range.clone()]) && clock[range].parse::<u32>().is_ok_and(|v| v <= max)
    };
    part(0..2, 23)
        && part(3..5, 59)
        && part(6..8, 59)
        && fraction.is_none_or(|f| all_digits(f) && f.len() <= 6)
}

fn valid_decimal(text: &str, precision: u32, scale: u32) -> bool {
    let body = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = match body.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (body, None),
    };
    if !all_digits(whole) || (whole.len() > 1 && whole.starts_with('0')) {
        return false;
    }
    match fraction {
        None if scale != 0 => return false,
        Some(f) if scale == 0 || f.len() != scale as usize || !all_digits(f) => return false,
        _ => {}
    }
    let digits = if whole == "0" { 0 } else { whole.len() };
    digits <= (precision - scale) as usize
}

fn partition_value(ty: &str, value: &Value) -> Result<Value, Error> {
    let text = match value {
        Value::Null => return Ok(Value::Null),
        Value::String(text) => text.as_str(),
        _ => return Err(invalid("Delta partition values must be strings or null")),
    };
    let bad = || invalid(format!("partition value {text:?} is not a canonical {ty}"));
    let ok = match ty {
        "string" => !text.is_empty(),
        "boolean" => matches!(text, "true" | "false"),
        "byte" => text.parse::<i8>().is_ok_and(|v| v.to_string() == text),
        "short" => text.parse::<i16>().is_ok_and(|v| v.to_string() == text),
        "integer" => text.parse::<i32>().is_ok_and(|v| v.to_string() == text),
        "long" => text.parse::<i64>().is_ok_and(|v| v.to_string() == text),
        "date" => valid_date(text),
        "timestamp" | "timestamp_ntz" => text
            .split_once(' ')
            .is_some_and(|(date, time)| valid_date(date) && valid_time(time)),
        other => {
            let (precision, scale) = parse_decimal(other).ok_or_else(bad)?;
            valid_decimal(text, precision, scale)
        }
    };
    if !ok {
        return Err(bad());
    }
    if ty == "timestamp" {
        let (date, time) = text.split_once(' ').ok_or_else(bad)?;
        return Ok(Value::String(format!("{date}T{time}Z")));
    }
    Ok(Value::String(text.to_owned()))
}

fn unsigned(file: &Value, key: &str) -> Result<u64, Error> {
    file.get(key)
        .and_then(Value::as_u64)
        .filter(|v| i64::try_from(*v).is_ok())
        .ok_or_else(|| field_error(key))
}

fn add_action<'a>(
    file: &'a Value,
    fields: &Value,
    partitions: &[Partition<'_>],
    commit: &Commit<'_>,
) -> Result<(&'a str, Option<Value>), Error> {
    let path = file
        .get("path")
        .and_then(Value::as_str)
        .filter(|path| valid_path(path))
        .ok_or_else(|| field_error("file path"))?;
    let sequence = file
        .get("sequence")
        .and_then(Value::as_i64)
        .filter(|s| (1..=commit.version + 1).contains(s))
        .ok_or_else(|| field_error("file sequence"))?;
    if commit.version == 0 && sequence != 1 {
        return Err(invalid(
            "the first Delta version cannot carry earlier files",
        ));
    }
    if sequence != commit.version + 1 {
        return Ok((path, None));
    }
    let rows = unsigned(file, "rows")?;
    let size = unsigned(file, "bytes")?;
    let modified = file
        .get("modified_ms")
        .and_then(Value::as_i64)
        .filter(|ms| *ms >= 0)
        .ok_or_else(|| field_error("modified_ms"))?;
    let tuple = file
        .get("partition")
        .and_then(Value::as_array)
        .filter(|tuple| tuple.len() == partitions.len())
        .ok_or_else(|| invalid("file partition tuple does not match the partition columns"))?;
    let mut values = Map::new();
    for (partition, value) in partitions.iter().zip(tuple) {
        values.insert(
            partition.name.to_owned(),
            partition_value(partition.ty, value)?,
        );
    }
    let metrics = file.get("metrics").ok_or_else(|| field_error("metrics"))?;
    if metrics.get("rows").and_then(Value::as_u64) != Some(rows) {
        return Err(Error::Encode(
            "file metrics disagree with its row count".into(),
        ));
    }
    let stats = stats(metrics, fields, rows)?;
    Ok((
        path,
        Some(json!({"add": {
            "path": path,
            "partitionValues": values,
            "size": size,
            "modificationTime": modified,
            "dataChange": true,
            "stats": stats,
        }})),
    ))
}

enum Node {
    Leaf(String),
    Tree(BTreeMap<String, Node>),
}

impl Node {
    fn insert(&mut self, path: &[String], leaf: String) -> Result<(), Error> {
        let Node::Tree(children) = self else {
            return Err(Error::Encode("conflicting statistics paths".into()));
        };
        match path {
            [] => Err(Error::Encode("empty statistics path".into())),
            [last] => children
                .insert(last.clone(), Node::Leaf(leaf))
                .map_or(Ok(()), |_| {
                    Err(Error::Encode("duplicate statistics path".into()))
                }),
            [head, rest @ ..] => children
                .entry(head.clone())
                .or_insert_with(|| Node::Tree(BTreeMap::new()))
                .insert(rest, leaf),
        }
    }

    fn write(&self, out: &mut String) {
        match self {
            Node::Leaf(text) => out.push_str(text),
            Node::Tree(children) => {
                out.push('{');
                for (index, (key, child)) in children.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push_str(&Value::from(key.as_str()).to_string());
                    out.push(':');
                    child.write(out);
                }
                out.push('}');
            }
        }
    }
}

fn leaf_type<'a>(fields: &'a Value, path: &[String]) -> Option<(&'a str, bool)> {
    let mut fields = fields;
    let mut nullable_ancestor = false;
    for (index, name) in path.iter().enumerate() {
        let field = fields
            .as_array()?
            .iter()
            .find(|field| field.get("name").and_then(Value::as_str) == Some(name))?;
        let ty = field.get("type")?;
        if index + 1 == path.len() {
            return ty.as_str().map(|ty| (ty, nullable_ancestor));
        }
        if ty.get("type").and_then(Value::as_str) != Some("struct") {
            return None;
        }
        nullable_ancestor |= field.get("nullable").and_then(Value::as_bool)?;
        fields = ty.get("fields")?;
    }
    None
}

fn stats(metrics: &Value, fields: &Value, rows: u64) -> Result<String, Error> {
    let columns = metrics
        .get("columns")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::Encode("file metrics lack columns".into()))?;
    let mut nulls = Node::Tree(BTreeMap::new());
    let mut mins = Node::Tree(BTreeMap::new());
    let mut maxes = Node::Tree(BTreeMap::new());
    for column in columns {
        let Some(path) = column
            .get("path")
            .and_then(Value::as_array)
            .map(|parts| {
                parts
                    .iter()
                    .map(|part| part.as_str().map(str::to_owned))
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or_else(|| Error::Encode("column metrics lack a path".into()))?
        else {
            return Err(Error::Encode("column metrics path is not text".into()));
        };
        let Some((ty, nullable_ancestor)) = leaf_type(fields, &path) else {
            continue;
        };
        let Some(null_count) = column.get("nulls").and_then(Value::as_u64) else {
            continue;
        };
        if nullable_ancestor {
            continue;
        }
        if null_count > rows {
            return Err(Error::Encode(
                "column null count exceeds the row count".into(),
            ));
        }
        nulls.insert(&path, null_count.to_string())?;
        let nan_free = (ty != "float" && ty != "double")
            || column.get("nans").and_then(Value::as_u64) == Some(0);
        if null_count == rows || !nan_free {
            continue;
        }
        if let Some(text) = bound(ty, column, true) {
            mins.insert(&path, text)?;
        }
        if let Some(text) = bound(ty, column, false) {
            maxes.insert(&path, text)?;
        }
    }
    let mut out = format!("{{\"numRecords\":{rows}");
    for (key, node) in [
        ("nullCount", &nulls),
        ("minValues", &mins),
        ("maxValues", &maxes),
    ] {
        if matches!(node, Node::Tree(children) if !children.is_empty()) {
            let _ = write!(out, ",\"{key}\":");
            node.write(&mut out);
        }
    }
    out.push('}');
    Ok(out)
}

fn civil(days: i64) -> Option<(i64, u32, u32)> {
    let z = days.checked_add(719_468)?;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (0..=9999).contains(&year).then_some((year, month, day))
}

fn format_date(days: i64) -> Option<String> {
    let (year, month, day) = civil(days)?;
    Some(format!("{year:04}-{month:02}-{day:02}"))
}

fn format_millis(millis: i64) -> Option<String> {
    let date = format_date(millis.div_euclid(86_400_000))?;
    let rest = millis.rem_euclid(86_400_000);
    Some(format!(
        "{date}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3_600_000,
        rest % 3_600_000 / 60_000,
        rest % 60_000 / 1_000,
        rest % 1_000
    ))
}

fn decimal_text(unscaled: i128, scale: u32) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    let scale = scale as usize;
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

fn bound(ty: &str, column: &Value, lower: bool) -> Option<String> {
    let value = column.get(if lower { "min" } else { "max" })?;
    let class = column.get("bound_type")?.as_str()?;
    match ty {
        "byte" | "short" | "integer" | "long" if class == "int" => {
            let v = value.as_i64()?;
            let fits = match ty {
                "byte" => i8::try_from(v).is_ok(),
                "short" => i16::try_from(v).is_ok(),
                "integer" => i32::try_from(v).is_ok(),
                _ => true,
            };
            fits.then(|| v.to_string())
        }
        "float" | "double" if class == "float" => {
            Number::from_f64(value.as_f64()?).map(|n| n.to_string())
        }
        "date" if class == "int" => format_date(value.as_i64()?).map(|d| format!("\"{d}\"")),
        "timestamp" if class == "int" => {
            let micros = value.as_i64()?;
            let millis =
                micros.div_euclid(1_000) + i64::from(!lower && micros.rem_euclid(1_000) != 0);
            format_millis(millis).map(|t| format!("\"{t}\""))
        }
        "string" if class == "utf8" => {
            let text = value.as_str()?;
            (text.len() <= MAX_STRING_BOUND).then(|| Value::from(text).to_string())
        }
        other if class == "decimal" => {
            let (_, scale) = parse_decimal(other)?;
            let unscaled = value.as_str()?.parse::<i128>().ok()?;
            (unscaled.unsigned_abs().to_string().len() <= MAX_DECIMAL_BOUND_DIGITS)
                .then(|| decimal_text(unscaled, scale))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";
    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    fn field(name: &str, ty: Value, nullable: bool) -> Value {
        json!({"name": name, "type": ty, "nullable": nullable, "metadata": {}})
    }

    fn contract(fields: Vec<Value>, partitions: &[&str]) -> Value {
        let keys: Vec<Value> = partitions
            .iter()
            .map(|c| json!({"column": c, "transform": "identity"}))
            .collect();
        json!({
            "format": "delta",
            "schema": {"type": "struct", "fields": fields},
            "layout": if keys.is_empty() { Value::Null } else { json!({"partition_by": keys}) },
        })
    }

    fn file(path: &str, sequence: i64, rows: u64, partition: Value, columns: Value) -> Value {
        json!({
            "name": "part-00000001.parquet", "ordinal": 1, "rows": rows, "bytes": 1234,
            "modified_ms": 1_700_000_000_123_i64, "sha256": "00", "partition": partition,
            "metrics": {"rows": rows, "offsets": [4], "groups": [rows], "columns": columns},
            "path": path, "sequence": sequence,
        })
    }

    fn run(
        contract: &Value,
        files: &[Value],
        removed: &[Value],
        version: i64,
    ) -> Result<Vec<Value>, Error> {
        let commit = Commit {
            contract,
            files,
            removed,
            root_uri: "file:///tmp/t",
            uuid: UUID,
            version,
            timestamp_ms: 1_700_000_001_000,
            token: TOKEN,
        };
        encode(&commit).map(|bytes| {
            let text = String::from_utf8(bytes).unwrap();
            assert!(text.ends_with('\n'));
            text.lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect()
        })
    }

    fn stats_of(action: &Value) -> (String, Value) {
        let text = action["add"]["stats"].as_str().unwrap().to_owned();
        let parsed = serde_json::from_str(&text).unwrap();
        (text, parsed)
    }

    #[test]
    fn first_version_has_protocol_metadata_and_adds() {
        let c = contract(vec![field("a", json!("long"), false)], &[]);
        let f = file("data-abc/part-00000001.parquet", 1, 3, json!([]), json!([]));
        let lines = run(&c, &[f], &[], 0).unwrap();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0]["commitInfo"]["txnId"], TOKEN);
        assert_eq!(
            lines[1]["protocol"],
            json!({"minReaderVersion": 1, "minWriterVersion": 2})
        );
        assert_eq!(lines[2]["metaData"]["id"], UUID);
        assert_eq!(lines[2]["metaData"]["partitionColumns"], json!([]));
        let schema: Value =
            serde_json::from_str(lines[2]["metaData"]["schemaString"].as_str().unwrap()).unwrap();
        assert_eq!(schema, c["schema"]);
        assert_eq!(lines[3]["add"]["partitionValues"], json!({}));
        assert_eq!(lines[3]["add"]["size"], 1234);
        assert_eq!(lines[3]["add"]["modificationTime"], 1_700_000_000_123_i64);
        assert_eq!(stats_of(&lines[3]).0, "{\"numRecords\":3}");
    }

    #[test]
    fn nested_timestamp_ntz_requires_table_features() {
        let nested = json!({"type": "array", "elementType": {"type": "struct",
            "fields": [field("t", json!("timestamp_ntz"), true)]}, "containsNull": true});
        let c = contract(
            vec![field("a", json!("long"), true), field("n", nested, true)],
            &[],
        );
        let f = file("data-abc/part-00000001.parquet", 1, 1, json!([]), json!([]));
        let lines = run(&c, &[f], &[], 0).unwrap();
        assert_eq!(
            lines[1]["protocol"],
            json!({"minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": ["timestampNtz"], "writerFeatures": ["timestampNtz"]})
        );
    }

    #[test]
    fn later_versions_add_new_files_and_remove_only_targets() {
        let c = contract(vec![field("a", json!("long"), false)], &[]);
        let old = file("data-abc/part-00000001.parquet", 1, 3, json!([]), json!([]));
        let kept = file("data-def/part-00000001.parquet", 2, 5, json!([]), json!([]));
        let new = file("data-ghi/part-00000001.parquet", 3, 7, json!([]), json!([]));
        let gone = json!({"path": "data-xyz/part-00000002.parquet"});
        let lines = run(&c, &[old, kept, new], &[gone], 2).unwrap();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[1]["remove"]["path"], "data-xyz/part-00000002.parquet");
        assert_eq!(
            lines[1]["remove"]["deletionTimestamp"],
            1_700_000_001_000_i64
        );
        assert_eq!(lines[1]["remove"]["dataChange"], true);
        assert_eq!(lines[2]["add"]["path"], "data-ghi/part-00000001.parquet");
        assert!(
            lines
                .iter()
                .all(|l| l.get("protocol").is_none() && l.get("metaData").is_none())
        );
        assert_eq!(
            lines[0]["commitInfo"]["operationParameters"]["mode"],
            "Overwrite"
        );
    }

    #[test]
    fn partition_values_are_canonical_strings_or_null() {
        let fields = vec![
            field("v", json!("long"), false),
            field("s", json!("string"), true),
            field("d", json!("date"), true),
            field("z", json!("timestamp"), true),
            field("n", json!("timestamp_ntz"), true),
            field("m", json!("decimal(6,2)"), true),
            field("b", json!("boolean"), true),
            field("i", json!("short"), true),
        ];
        let c = contract(fields, &["s", "d", "z", "n", "m", "b", "i"]);
        let tuple = json!([
            "a/b%=é #",
            "2021-02-28",
            "2021-01-02 03:04:05.500000",
            "2021-01-02 03:04:05",
            "-0.10",
            "true",
            "-7"
        ]);
        let f = file("data-abc/part-00000001.parquet", 1, 1, tuple, json!([]));
        let lines = run(&c, &[f], &[], 0).unwrap();
        assert_eq!(
            lines[3]["add"]["partitionValues"],
            json!({"s": "a/b%=é #", "d": "2021-02-28", "z": "2021-01-02T03:04:05.500000Z",
                "n": "2021-01-02 03:04:05", "m": "-0.10", "b": "true", "i": "-7"})
        );
        let nulls = file(
            "data-abc/part-00000001.parquet",
            1,
            1,
            json!([null, null, null, null, null, null, null]),
            json!([]),
        );
        let lines = run(&c, &[nulls], &[], 0).unwrap();
        assert_eq!(lines[3]["add"]["partitionValues"]["s"], Value::Null);
        assert_eq!(lines[3]["add"]["partitionValues"]["z"], Value::Null);
    }

    #[test]
    fn malformed_partition_values_are_rejected() {
        let c = contract(
            vec![
                field("v", json!("long"), false),
                field("p", json!("decimal(6,2)"), true),
            ],
            &["p"],
        );
        for bad in [
            json!(""),
            json!("1.5"),
            json!("1234567.00"),
            json!("01.00"),
            json!(5),
            json!("1e2"),
        ] {
            let f = file(
                "data-abc/part-00000001.parquet",
                1,
                1,
                json!([bad]),
                json!([]),
            );
            assert!(matches!(
                run(&c, &[f], &[], 0),
                Err(Error::InvalidLayout(_))
            ));
        }
        let c = contract(
            vec![
                field("v", json!("long"), false),
                field("p", json!("string"), true),
            ],
            &["p"],
        );
        let f = file(
            "data-abc/part-00000001.parquet",
            1,
            1,
            json!([""]),
            json!([]),
        );
        assert!(run(&c, &[f], &[], 0).is_err());
        let f = file("data-abc/part-00000001.parquet", 1, 1, json!([]), json!([]));
        assert!(run(&c, &[f], &[], 0).is_err());
    }

    #[test]
    fn statistics_cover_safe_bounds_and_nested_fields() {
        let nested = json!({"type": "struct", "fields": [field("x", json!("integer"), false)]});
        let c = contract(
            vec![
                field("i", json!("long"), true),
                field("f", json!("double"), true),
                field("d", json!("date"), true),
                field("t", json!("timestamp"), true),
                field("s", json!("string"), true),
                field("m", json!("decimal(9,2)"), true),
                field("w", json!("decimal(30,2)"), true),
                field("n", nested, false),
                field(
                    "o",
                    json!({"type": "struct", "fields": [field("y", json!("long"), true)]}),
                    true,
                ),
                field("b", json!("boolean"), true),
                field("z", json!("timestamp_ntz"), true),
                field(
                    "l",
                    json!({"type": "array", "elementType": "long", "containsNull": true}),
                    true,
                ),
                field("e", json!("long"), true),
            ],
            &[],
        );
        let columns = json!([
            {"path": ["i"], "nulls": 1, "values": 5, "bound_type": "int", "min": -3, "max": 9},
            {"path": ["f"], "nulls": 0, "nans": 0, "values": 5, "bound_type": "float", "min": -0.5, "max": 2.5},
            {"path": ["d"], "nulls": 0, "values": 5, "bound_type": "int", "min": 0, "max": 19000},
            {"path": ["t"], "nulls": 0, "values": 5, "bound_type": "int", "min": 1_500, "max": -1_500},
            {"path": ["s"], "nulls": 0, "values": 5, "bound_type": "utf8", "min": "a\"é", "max": "zz"},
            {"path": ["m"], "nulls": 0, "values": 5, "bound_type": "decimal", "min": "-10", "max": "12345"},
            {"path": ["w"], "nulls": 0, "values": 5, "bound_type": "decimal", "min": "-10", "max": "1234567890123456789"},
            {"path": ["n", "x"], "nulls": 0, "values": 5, "bound_type": "int", "min": 1, "max": 2},
            {"path": ["o", "y"], "nulls": 2, "values": 5, "bound_type": "int", "min": 1, "max": 2},
            {"path": ["b"], "nulls": 2, "values": 5, "bound_type": "bool", "min": false, "max": true},
            {"path": ["z"], "nulls": 0, "values": 5, "bound_type": "int", "min": 1, "max": 2},
            {"path": ["l", "list", "element"], "nulls": 0, "values": 9, "bound_type": "int", "min": 1, "max": 2},
            {"path": ["e"], "nulls": 5, "values": 5}
        ]);
        let f = file("data-abc/part-00000001.parquet", 1, 5, json!([]), columns);
        let lines = run(&c, &[f], &[], 0).unwrap();
        let (_, stats) = stats_of(&lines[3]);
        assert_eq!(stats["numRecords"], 5);
        assert_eq!(
            stats["nullCount"],
            json!({"i": 1, "f": 0, "d": 0, "t": 0, "s": 0, "m": 0, "w": 0,
                "n": {"x": 0}, "b": 2, "z": 0, "e": 5})
        );
        assert_eq!(
            stats["minValues"],
            json!({"i": -3, "f": -0.5, "d": "1970-01-01", "t": "1970-01-01T00:00:00.001Z",
                "s": "a\"é", "m": -0.1, "w": -0.1, "n": {"x": 1}})
        );
        assert_eq!(
            stats["maxValues"],
            json!({"i": 9, "f": 2.5, "d": "2022-01-08", "t": "1969-12-31T23:59:59.999Z",
                "s": "zz", "m": 123.45, "n": {"x": 2}})
        );
    }

    #[test]
    fn decimal_bounds_keep_the_declared_scale() {
        let c = contract(vec![field("m", json!("decimal(9,2)"), true)], &[]);
        let columns = json!([{"path": ["m"], "nulls": 0, "values": 2, "bound_type": "decimal",
            "min": "-10", "max": "100"}]);
        let f = file("data-abc/part-00000001.parquet", 1, 2, json!([]), columns);
        let lines = run(&c, &[f], &[], 0).unwrap();
        let (text, _) = stats_of(&lines[3]);
        assert!(text.contains("\"minValues\":{\"m\":-0.10}"));
        assert!(text.contains("\"maxValues\":{\"m\":1.00}"));
    }

    #[test]
    fn unsafe_floats_and_missing_nulls_drop_bounds() {
        let c = contract(
            vec![
                field("f", json!("double"), true),
                field("i", json!("long"), true),
            ],
            &[],
        );
        let columns = json!([
            {"path": ["f"], "nulls": 0, "nans": 1, "values": 2, "bound_type": "float", "min": 1.0, "max": 2.0},
            {"path": ["i"], "values": 2, "bound_type": "int", "min": 1, "max": 2}
        ]);
        let f = file("data-abc/part-00000001.parquet", 1, 2, json!([]), columns);
        let lines = run(&c, &[f], &[], 0).unwrap();
        let (_, stats) = stats_of(&lines[3]);
        assert_eq!(stats["nullCount"], json!({"f": 0}));
        assert!(stats.get("minValues").is_none() && stats.get("maxValues").is_none());
    }

    #[test]
    fn invalid_commits_are_rejected() {
        let c = contract(vec![field("a", json!("long"), false)], &[]);
        let f = |path: &str, seq: i64| file(path, seq, 1, json!([]), json!([]));
        let ok = f("data-abc/part-00000001.parquet", 1);
        for path in [
            "../data-abc/part-00000001.parquet",
            "data-a_c/part-00000001.parquet",
            "part-00000001.parquet",
            "data-abc/part-1.csv",
            "data-abc/x/part-00000001.parquet",
        ] {
            assert!(run(&c, &[f(path, 1)], &[], 0).is_err(), "{path}");
        }
        assert!(run(&c, &[ok.clone(), ok.clone()], &[], 0).is_err());
        assert!(run(&c, &[f("data-abc/part-00000001.parquet", 2)], &[], 0).is_err());
        assert!(run(&c, &[f("data-abc/part-00000001.parquet", 3)], &[], 1).is_err());
        let live_removed = json!({"path": "data-abc/part-00000001.parquet"});
        assert!(
            run(
                &c,
                std::slice::from_ref(&ok),
                std::slice::from_ref(&live_removed),
                0
            )
            .is_err()
        );
        let removed = json!({"path": "data-zzz/part-00000001.parquet"});
        assert!(
            run(
                &c,
                std::slice::from_ref(&ok),
                &[removed.clone(), removed],
                1
            )
            .is_err()
        );
        let mut mismatch = ok.clone();
        mismatch["metrics"]["rows"] = json!(9);
        assert!(matches!(
            run(&c, &[mismatch], &[], 0),
            Err(Error::Encode(_))
        ));
        let mut other = c.clone();
        other["format"] = json!("iceberg");
        assert!(run(&other, &[ok], &[], 0).is_err());
    }

    #[test]
    fn invalid_schemas_and_partitions_are_rejected() {
        let f = file("data-abc/part-00000001.parquet", 1, 1, json!([]), json!([]));
        let cases = [
            contract(vec![], &[]),
            contract(
                vec![
                    field("a", json!("long"), true),
                    field("A", json!("long"), true),
                ],
                &[],
            ),
            contract(vec![field("a", json!("time"), true)], &[]),
            contract(vec![field("a", json!("decimal(39,0)"), true)], &[]),
            contract(vec![field("a", json!("decimal(5,6)"), true)], &[]),
            contract(vec![field("a", json!("long"), true)], &["a"]),
            contract(
                vec![
                    field("a", json!("long"), true),
                    field("b", json!("double"), true),
                ],
                &["b"],
            ),
            contract(
                vec![
                    field("a", json!("long"), true),
                    field("b", json!("long"), true),
                ],
                &["b", "b"],
            ),
            contract(
                vec![
                    field("a", json!("long"), true),
                    field("b", json!("long"), true),
                ],
                &["zz"],
            ),
        ];
        for case in &cases {
            assert!(matches!(
                run(case, std::slice::from_ref(&f), &[], 0),
                Err(Error::InvalidLayout(_))
            ));
        }
        let mut transform = contract(
            vec![
                field("a", json!("long"), true),
                field("b", json!("long"), true),
            ],
            &["b"],
        );
        transform["layout"]["partition_by"][0]["transform"] = json!("bucket(4)");
        assert!(run(&transform, &[f], &[], 0).is_err());
    }

    #[test]
    fn civil_dates_round_trip_known_values() {
        assert_eq!(format_date(0).as_deref(), Some("1970-01-01"));
        assert_eq!(format_date(-719_162).as_deref(), Some("0001-01-01"));
        assert_eq!(format_date(11_016).as_deref(), Some("2000-02-29"));
        assert_eq!(format_date(2_932_896).as_deref(), Some("9999-12-31"));
        assert!(format_date(2_932_897).is_none());
        assert!(format_date(-719_529).is_none());
        assert!(valid_date("2000-02-29") && !valid_date("1900-02-29") && !valid_date("2021-13-01"));
    }
}
