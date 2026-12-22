use std::collections::HashSet;

use serde_json::{Map, Value, json};

use crate::Error;
use crate::layout::PartitionTransform;

const FIRST_PARTITION_FIELD_ID: i64 = 1000;
const NO_PARTITION_FIELD_ID: i64 = 999;

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidLayout(message.into())
}

fn text<'a>(value: &'a Value, key: &str, what: &str) -> Result<&'a str, Error> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("{what} lacks string {key:?}")))
}

fn whole(value: &Value, key: &str, what: &str) -> Result<i64, Error> {
    value
        .get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid(format!("{what} lacks integer {key:?}")))
}

fn count(value: &Value, key: &str, what: &str) -> Result<u64, Error> {
    value
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid(format!("{what} lacks non-negative integer {key:?}")))
}

fn array<'a>(value: &'a Value, key: &str, what: &str) -> Result<&'a Vec<Value>, Error> {
    value
        .get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| invalid(format!("{what} lacks array {key:?}")))
}

fn max_field_id(value: &Value) -> i64 {
    match value {
        Value::Object(map) => map
            .iter()
            .map(|(key, child)| match key.as_str() {
                "id" | "element-id" | "key-id" | "value-id" => {
                    child.as_i64().unwrap_or(0).max(max_field_id(child))
                }
                _ => max_field_id(child),
            })
            .max()
            .unwrap_or(0),
        Value::Array(items) => items.iter().map(max_field_id).max().unwrap_or(0),
        _ => 0,
    }
}

fn is_decimal(kind: &str) -> bool {
    kind.starts_with("decimal(")
}

fn transform_fits(transform: PartitionTransform, kind: &str) -> bool {
    let temporal = matches!(kind, "timestamp" | "timestamptz");
    match transform {
        PartitionTransform::Identity => true,
        PartitionTransform::Year | PartitionTransform::Month | PartitionTransform::Day => {
            temporal || kind == "date"
        }
        PartitionTransform::Hour => temporal,
        PartitionTransform::Bucket(n) => {
            n > 0
                && i32::try_from(n).is_ok()
                && (is_decimal(kind)
                    || temporal
                    || matches!(kind, "int" | "long" | "date" | "time" | "string" | "binary"))
        }
        PartitionTransform::Truncate(width) => {
            width > 0
                && i32::try_from(width).is_ok()
                && (is_decimal(kind) || matches!(kind, "int" | "long" | "string"))
        }
    }
}

fn transform_name(transform: PartitionTransform) -> String {
    match transform {
        PartitionTransform::Identity => "identity".into(),
        PartitionTransform::Year => "year".into(),
        PartitionTransform::Month => "month".into(),
        PartitionTransform::Day => "day".into(),
        PartitionTransform::Hour => "hour".into(),
        PartitionTransform::Bucket(n) => format!("bucket[{n}]"),
        PartitionTransform::Truncate(width) => format!("truncate[{width}]"),
    }
}

fn field_suffix(transform: PartitionTransform) -> String {
    match transform {
        PartitionTransform::Identity => String::new(),
        PartitionTransform::Year => "_year".into(),
        PartitionTransform::Month => "_month".into(),
        PartitionTransform::Day => "_day".into(),
        PartitionTransform::Hour => "_hour".into(),
        PartitionTransform::Bucket(n) => format!("_bucket_{n}"),
        PartitionTransform::Truncate(width) => format!("_trunc_{width}"),
    }
}

struct Column<'a> {
    id: i64,
    kind: &'a str,
}

fn column<'a>(fields: &'a [Value], name: &str) -> Result<Column<'a>, Error> {
    let field = fields
        .iter()
        .find(|f| f.get("name").and_then(Value::as_str) == Some(name))
        .ok_or_else(|| invalid(format!("layout column {name:?} is not in the table schema")))?;
    Ok(Column {
        id: whole(field, "id", "schema field")?,
        kind: field.get("type").and_then(Value::as_str).unwrap_or(""),
    })
}

fn layout_keys<'a>(layout: &'a Value, key: &str) -> Result<&'a [Value], Error> {
    match layout.get(key) {
        None | Some(Value::Null) => Ok(&[]),
        Some(Value::Array(items)) => Ok(items),
        Some(_) => Err(invalid(format!("layout {key:?} must be an array"))),
    }
}

fn partition_spec(layout: &Value, fields: &[Value]) -> Result<Value, Error> {
    let names: HashSet<&str> = fields
        .iter()
        .filter_map(|f| f.get("name").and_then(Value::as_str))
        .collect();
    let mut taken = HashSet::new();
    let mut out = Vec::new();
    for (index, key) in layout_keys(layout, "partition_by")?.iter().enumerate() {
        let name = text(key, "column", "partition key")?;
        let transform = PartitionTransform::parse(text(key, "transform", "partition key")?)
            .ok_or_else(|| invalid(format!("partition key {name:?} has an unknown transform")))?;
        let source = column(fields, name)?;
        if !transform_fits(transform, source.kind) {
            return Err(invalid(format!(
                "partition key {name:?} cannot apply {transform:?} to {:?}",
                source.kind
            )));
        }
        let identity = transform == PartitionTransform::Identity;
        let mut field_name = format!("{name}{}", field_suffix(transform));
        while taken.contains(&field_name)
            || (names.contains(field_name.as_str()) && !(identity && field_name == name))
        {
            field_name.push('_');
        }
        taken.insert(field_name.clone());
        out.push(json!({
            "source-id": source.id,
            "field-id": FIRST_PARTITION_FIELD_ID + index as i64,
            "name": field_name,
            "transform": transform_name(transform),
        }));
    }
    Ok(json!({"spec-id": 0, "fields": out}))
}

fn sort_order(layout: &Value, fields: &[Value]) -> Result<Vec<Value>, Error> {
    let keys = layout_keys(layout, "sort")?;
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let name = text(key, "column", "sort key")?;
        let source = column(fields, name)?;
        if matches!(source.kind, "float" | "double") {
            return Ok(Vec::new());
        }
        let direction = match text(key, "direction", "sort key")? {
            "asc" => "asc",
            "desc" => "desc",
            other => return Err(invalid(format!("unknown sort direction {other:?}"))),
        };
        let nulls = match text(key, "nulls", "sort key")? {
            "first" => "nulls-first",
            "last" => "nulls-last",
            other => return Err(invalid(format!("unknown null order {other:?}"))),
        };
        out.push(json!({
            "transform": "identity",
            "source-id": source.id,
            "direction": direction,
            "null-order": nulls,
        }));
    }
    Ok(out)
}

#[derive(Default)]
struct Totals {
    files: u64,
    rows: u64,
    bytes: u64,
}

impl Totals {
    fn add(&mut self, file: &Value) -> Result<(), Error> {
        let sum = |a: u64, b: u64| {
            a.checked_add(b)
                .ok_or_else(|| invalid("file totals overflow"))
        };
        self.files = sum(self.files, 1)?;
        self.rows = sum(self.rows, count(file, "rows", "file")?)?;
        self.bytes = sum(self.bytes, count(file, "bytes", "file")?)?;
        Ok(())
    }
}

fn summary(commit: &super::Commit<'_>, sequence: i64) -> Result<Value, Error> {
    let (mut added, mut live, mut removed) =
        (Totals::default(), Totals::default(), Totals::default());
    let mut partitions = HashSet::new();
    for file in commit.files {
        let origin = whole(file, "sequence", "file")?;
        if !(1..=sequence).contains(&origin) {
            return Err(invalid(format!(
                "file sequence {origin} is outside 1..={sequence}"
            )));
        }
        live.add(file)?;
        if origin == sequence {
            added.add(file)?;
            partitions.insert(file.get("partition").map(Value::to_string));
        }
    }
    for file in commit.removed {
        let origin = whole(file, "sequence", "removed file")?;
        if !(1..sequence).contains(&origin) {
            return Err(invalid(format!(
                "removed file sequence {origin} is outside 1..{sequence}"
            )));
        }
        removed.add(file)?;
        partitions.insert(file.get("partition").map(Value::to_string));
    }
    let operation = match (added.files, removed.files) {
        (_, 0) => "append",
        (0, _) => "delete",
        _ => "overwrite",
    };
    let mut map = Map::new();
    for (key, value) in [
        ("operation", operation.to_owned()),
        ("added-data-files", added.files.to_string()),
        ("added-records", added.rows.to_string()),
        ("added-files-size", added.bytes.to_string()),
        ("deleted-data-files", removed.files.to_string()),
        ("deleted-records", removed.rows.to_string()),
        ("removed-files-size", removed.bytes.to_string()),
        ("total-data-files", live.files.to_string()),
        ("total-records", live.rows.to_string()),
        ("total-files-size", live.bytes.to_string()),
        ("total-delete-files", "0".to_owned()),
        ("total-position-deletes", "0".to_owned()),
        ("total-equality-deletes", "0".to_owned()),
        ("changed-partition-count", partitions.len().to_string()),
    ] {
        map.insert(key.to_owned(), Value::String(value));
    }
    Ok(Value::Object(map))
}

fn history(previous: Option<&Value>, key: &str) -> Result<Vec<Value>, Error> {
    match previous {
        None => Ok(Vec::new()),
        Some(p) => array(p, key, "previous metadata").cloned(),
    }
}

fn check_previous(
    commit: &super::Commit<'_>,
    previous: Option<&Value>,
    schema: &Value,
    spec: &Value,
    orders: &Value,
) -> Result<(), Error> {
    let Some(p) = previous else {
        return if commit.version == 0 {
            Ok(())
        } else {
            Err(invalid("a later table version needs its previous metadata"))
        };
    };
    let matches = whole(p, "format-version", "previous metadata")? == 2
        && text(p, "table-uuid", "previous metadata")? == commit.uuid
        && text(p, "location", "previous metadata")? == commit.root_uri
        && whole(p, "last-sequence-number", "previous metadata")? == commit.version
        && whole(p, "current-snapshot-id", "previous metadata")? == commit.version
        && array(p, "snapshots", "previous metadata")?.len() as i64 == commit.version
        && p["schemas"] == json!([schema])
        && p["partition-specs"] == json!([spec])
        && p["sort-orders"] == *orders;
    if matches {
        Ok(())
    } else {
        Err(invalid(
            "previous metadata does not belong to this table version and contract",
        ))
    }
}

pub(super) fn encode(
    commit: &super::Commit<'_>,
    previous: Option<&Value>,
) -> Result<(Value, Vec<u8>, Vec<u8>), Error> {
    if commit.version < 0 {
        return Err(invalid("table version cannot be negative"));
    }
    let sequence = commit
        .version
        .checked_add(1)
        .ok_or_else(|| invalid("table version overflows"))?;
    if text(commit.contract, "format", "contract")? != "iceberg" {
        return Err(invalid("contract is not an Iceberg table"));
    }
    let schema = commit
        .contract
        .get("schema")
        .filter(|s| s.get("fields").is_some_and(Value::is_array))
        .ok_or_else(|| invalid("contract lacks an Iceberg schema"))?;
    let fields = array(schema, "fields", "schema")?;
    let layout = commit.contract.get("layout").unwrap_or(&Value::Null);
    let spec = partition_spec(layout, fields)?;
    let sort_fields = sort_order(layout, fields)?;
    let sort_id = i32::from(!sort_fields.is_empty());
    let mut orders = vec![json!({"order-id": 0, "fields": []})];
    if sort_id != 0 {
        orders.push(json!({"order-id": sort_id, "fields": sort_fields}));
    }
    let orders = Value::Array(orders);
    check_previous(commit, previous, schema, &spec, &orders)?;
    let snapshot_summary = summary(commit, sequence)?;

    let root = commit.root_uri;
    let manifest_uri = format!("{root}/metadata/{}.avro", commit.token);
    let list_uri = format!("{root}/metadata/snap-{}.avro", commit.token);
    let (manifest, list) = super::manifest::encode(commit, &spec, sort_id, &manifest_uri)?;

    let last_updated = match previous {
        Some(p) => commit
            .timestamp_ms
            .max(whole(p, "last-updated-ms", "previous metadata")?),
        None => commit.timestamp_ms,
    };
    let mut snapshot = Map::new();
    snapshot.insert("snapshot-id".into(), sequence.into());
    if commit.version > 0 {
        snapshot.insert("parent-snapshot-id".into(), commit.version.into());
    }
    snapshot.insert("sequence-number".into(), sequence.into());
    snapshot.insert("timestamp-ms".into(), last_updated.into());
    snapshot.insert("manifest-list".into(), list_uri.into());
    snapshot.insert("summary".into(), snapshot_summary);
    snapshot.insert("schema-id".into(), 0.into());

    let mut snapshots = history(previous, "snapshots")?;
    snapshots.push(Value::Object(snapshot));
    let mut snapshot_log = history(previous, "snapshot-log")?;
    snapshot_log.push(json!({"timestamp-ms": last_updated, "snapshot-id": sequence}));
    let mut metadata_log = history(previous, "metadata-log")?;
    if let Some(p) = previous {
        metadata_log.push(json!({
            "timestamp-ms": whole(p, "last-updated-ms", "previous metadata")?,
            "metadata-file": format!("{root}/metadata/v{}.metadata.json", commit.version),
        }));
    }
    let last_partition_id = spec["fields"]
        .as_array()
        .map_or(0, |f| f.len() as i64)
        .checked_sub(1)
        .map_or(NO_PARTITION_FIELD_ID, |n| FIRST_PARTITION_FIELD_ID + n);

    let metadata = json!({
        "format-version": 2,
        "table-uuid": commit.uuid,
        "location": root,
        "last-sequence-number": sequence,
        "last-updated-ms": last_updated,
        "last-column-id": max_field_id(schema),
        "current-schema-id": 0,
        "schemas": [schema],
        "default-spec-id": 0,
        "partition-specs": [spec],
        "last-partition-id": last_partition_id,
        "default-sort-order-id": sort_id,
        "sort-orders": orders,
        "properties": {},
        "current-snapshot-id": sequence,
        "snapshots": snapshots,
        "snapshot-log": snapshot_log,
        "metadata-log": metadata_log,
        "refs": {"main": {"snapshot-id": sequence, "type": "branch"}},
    });
    Ok((metadata, manifest, list))
}
