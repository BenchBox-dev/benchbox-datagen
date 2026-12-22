use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::Commit;
use crate::Error;

const STATUS_EXISTING: i32 = 0;
const STATUS_ADDED: i32 = 1;
const STATUS_DELETED: i32 = 2;

fn bad(message: impl Into<String>) -> Error {
    Error::InvalidLayout(message.into())
}

#[derive(Debug, Clone, PartialEq)]
enum Av {
    Null,
    Bool(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Bytes(Vec<u8>),
    Str(String),
    Fixed(Vec<u8>),
    Array(Vec<Av>),
    Record(Vec<Av>),
    Union(i64, Box<Av>),
}

impl Av {
    fn some(self) -> Av {
        Av::Union(1, Box::new(self))
    }

    fn none() -> Av {
        Av::Union(0, Box::new(Av::Null))
    }

    fn opt(value: Option<Av>) -> Av {
        value.map_or_else(Av::none, Av::some)
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Av::Null => {}
            Av::Bool(v) => out.push(u8::from(*v)),
            Av::Int(v) => varint(out, i64::from(*v)),
            Av::Long(v) => varint(out, *v),
            Av::Float(v) => out.extend_from_slice(&v.to_le_bytes()),
            Av::Double(v) => out.extend_from_slice(&v.to_le_bytes()),
            Av::Bytes(v) => {
                varint(out, v.len() as i64);
                out.extend_from_slice(v);
            }
            Av::Str(v) => {
                varint(out, v.len() as i64);
                out.extend_from_slice(v.as_bytes());
            }
            Av::Fixed(v) => out.extend_from_slice(v),
            Av::Array(items) => {
                if !items.is_empty() {
                    varint(out, items.len() as i64);
                    items.iter().for_each(|item| item.encode(out));
                }
                out.push(0);
            }
            Av::Record(fields) => fields.iter().for_each(|field| field.encode(out)),
            Av::Union(index, value) => {
                varint(out, *index);
                value.encode(out);
            }
        }
    }
}

fn varint(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    while zigzag >= 0x80 {
        out.push((zigzag as u8 & 0x7f) | 0x80);
        zigzag >>= 7;
    }
    out.push(zigzag as u8);
}

fn container(
    schema: &Value,
    metadata: &[(&str, Vec<u8>)],
    records: &[Av],
    sync: [u8; 16],
) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    let mut entries: Vec<(&str, Vec<u8>)> = vec![
        ("avro.schema", schema.to_string().into_bytes()),
        ("avro.codec", b"null".to_vec()),
    ];
    entries.extend(metadata.iter().map(|(k, v)| (*k, v.clone())));
    varint(&mut out, entries.len() as i64);
    for (key, value) in &entries {
        Av::Str((*key).to_owned()).encode(&mut out);
        Av::Bytes(value.clone()).encode(&mut out);
    }
    out.push(0);
    out.extend_from_slice(&sync);
    if !records.is_empty() {
        let mut body = Vec::new();
        records.iter().for_each(|record| record.encode(&mut body));
        varint(&mut out, records.len() as i64);
        varint(&mut out, body.len() as i64);
        out.extend_from_slice(&body);
        out.extend_from_slice(&sync);
    }
    out
}

fn sync_marker(token: &str, kind: &str) -> [u8; 16] {
    let digest = Sha256::new()
        .chain_update(token.as_bytes())
        .chain_update([0])
        .chain_update(kind.as_bytes())
        .finalize();
    let mut sync = [0u8; 16];
    sync.copy_from_slice(&digest[..16]);
    sync
}

#[derive(Debug, Clone, PartialEq)]
enum Prim {
    Bool,
    Int,
    Long,
    Float,
    Double,
    Date,
    Time,
    Timestamp(bool),
    Str,
    Uuid,
    Binary,
    Fixed(usize),
    Decimal(u32, u32),
}

fn parse_prim(text: &str) -> Option<Prim> {
    let text = text.trim();
    Some(match text {
        "boolean" => Prim::Bool,
        "int" => Prim::Int,
        "long" => Prim::Long,
        "float" => Prim::Float,
        "double" => Prim::Double,
        "date" => Prim::Date,
        "time" => Prim::Time,
        "timestamp" => Prim::Timestamp(false),
        "timestamptz" => Prim::Timestamp(true),
        "string" => Prim::Str,
        "uuid" => Prim::Uuid,
        "binary" => Prim::Binary,
        _ => {
            if let Some(inner) = text
                .strip_prefix("fixed[")
                .and_then(|t| t.strip_suffix(']'))
            {
                Prim::Fixed(inner.trim().parse().ok()?)
            } else {
                let inner = text.strip_prefix("decimal(")?.strip_suffix(')')?;
                let (p, s) = inner.split_once(',')?;
                let (p, s) = (p.trim().parse().ok()?, s.trim().parse().ok()?);
                if p == 0 || p > 38 || s > p {
                    return None;
                }
                Prim::Decimal(p, s)
            }
        }
    })
}

struct Leaf {
    prim: Prim,
    bounded: bool,
}

fn collect_leaves(
    fields: &[Value],
    bounded: bool,
    leaves: &mut HashMap<i64, Leaf>,
) -> Result<(), Error> {
    for field in fields {
        let id = field["id"]
            .as_i64()
            .ok_or_else(|| bad("schema field without an id"))?;
        collect_type(id, &field["type"], bounded, leaves)?;
    }
    Ok(())
}

fn collect_type(
    id: i64,
    ty: &Value,
    bounded: bool,
    leaves: &mut HashMap<i64, Leaf>,
) -> Result<(), Error> {
    match ty {
        Value::String(text) => {
            let prim = parse_prim(text).ok_or_else(|| bad(format!("unsupported type {text:?}")))?;
            leaves.insert(id, Leaf { prim, bounded });
        }
        Value::Object(map) => match map.get("type").and_then(Value::as_str) {
            Some("struct") => {
                let fields = map
                    .get("fields")
                    .and_then(Value::as_array)
                    .ok_or_else(|| bad("struct without fields"))?;
                collect_leaves(fields, bounded, leaves)?;
            }
            Some("list") => {
                let element = map["element-id"]
                    .as_i64()
                    .ok_or_else(|| bad("list without element-id"))?;
                collect_type(element, &map["element"], false, leaves)?;
            }
            Some("map") => {
                let key = map["key-id"]
                    .as_i64()
                    .ok_or_else(|| bad("map without key-id"))?;
                let value = map["value-id"]
                    .as_i64()
                    .ok_or_else(|| bad("map without value-id"))?;
                collect_type(key, &map["key"], false, leaves)?;
                collect_type(value, &map["value"], false, leaves)?;
            }
            _ => return Err(bad("unsupported schema type object")),
        },
        _ => return Err(bad("malformed schema type")),
    }
    Ok(())
}

fn leaves_of(schema: &Value) -> Result<HashMap<i64, Leaf>, Error> {
    let fields = schema
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| bad("contract schema has no fields"))?;
    let mut leaves = HashMap::new();
    collect_leaves(fields, true, &mut leaves)?;
    Ok(leaves)
}

#[derive(Debug, Clone, PartialEq)]
enum Pv {
    Bool(bool),
    Int(i128),
    Float(f64),
    Str(String),
}

fn compare(a: &Pv, b: &Pv) -> Ordering {
    match (a, b) {
        (Pv::Bool(a), Pv::Bool(b)) => a.cmp(b),
        (Pv::Int(a), Pv::Int(b)) => a.cmp(b),
        (Pv::Float(a), Pv::Float(b)) => a.total_cmp(b),
        (Pv::Str(a), Pv::Str(b)) => a.as_bytes().cmp(b.as_bytes()),
        _ => Ordering::Equal,
    }
}

fn pow10(exponent: u32) -> i128 {
    10i128.pow(exponent)
}

fn decimal_width(precision: u32) -> usize {
    let limit = pow10(precision) - 1;
    (1..16usize)
        .find(|n| limit < (1i128 << (8 * n - 1)))
        .unwrap_or(16)
}

fn int_range(prim: &Prim) -> Option<(i128, i128)> {
    match prim {
        Prim::Int | Prim::Date => Some((i128::from(i32::MIN), i128::from(i32::MAX))),
        Prim::Long | Prim::Time | Prim::Timestamp(_) => {
            Some((i128::from(i64::MIN), i128::from(i64::MAX)))
        }
        Prim::Decimal(p, _) => Some((-(pow10(*p) - 1), pow10(*p) - 1)),
        _ => None,
    }
}

fn checked(prim: &Prim, value: Pv) -> Result<Pv, Error> {
    let ok = match (prim, &value) {
        (Prim::Bool, Pv::Bool(_)) | (Prim::Str, Pv::Str(_)) => true,
        (Prim::Float | Prim::Double, Pv::Float(v)) => !v.is_nan(),
        (_, Pv::Int(v)) => int_range(prim).is_some_and(|(lo, hi)| (lo..=hi).contains(v)),
        _ => false,
    };
    if ok {
        Ok(value)
    } else {
        Err(bad(format!("value {value:?} does not fit {prim:?}")))
    }
}

fn parse_decimal(text: &str, scale: u32) -> Option<i128> {
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, frac) = body.split_once('.').unwrap_or((body, ""));
    if frac.len() != scale as usize
        || whole.is_empty()
        || !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let magnitude: i128 = format!("{whole}{frac}").parse().ok()?;
    Some(if negative { -magnitude } else { magnitude })
}

fn parse_partition(prim: &Prim, value: &Value) -> Result<Option<Pv>, Error> {
    if value.is_null() {
        return Ok(None);
    }
    let parsed = match prim {
        Prim::Bool => value.as_bool().map(Pv::Bool),
        Prim::Int | Prim::Long | Prim::Date | Prim::Time | Prim::Timestamp(_) => {
            value.as_i64().map(|v| Pv::Int(i128::from(v)))
        }
        Prim::Float | Prim::Double => value.as_f64().map(Pv::Float),
        Prim::Str => value.as_str().map(|s| Pv::Str(s.to_owned())),
        Prim::Decimal(_, scale) => value
            .as_str()
            .and_then(|s| parse_decimal(s, *scale))
            .map(Pv::Int),
        Prim::Uuid | Prim::Binary | Prim::Fixed(_) => None,
    };
    let parsed = parsed.ok_or_else(|| bad(format!("partition value {value} is not {prim:?}")))?;
    checked(prim, parsed).map(Some)
}

fn minimal_be(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start < 15 {
        let (head, next) = (bytes[start], bytes[start + 1]);
        if (head == 0x00 && next & 0x80 == 0) || (head == 0xff && next & 0x80 != 0) {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

fn single_value(prim: &Prim, value: &Pv) -> Vec<u8> {
    match (prim, value) {
        (_, Pv::Bool(v)) => vec![u8::from(*v)],
        (Prim::Int | Prim::Date, Pv::Int(v)) => (*v as i32).to_le_bytes().to_vec(),
        (Prim::Decimal(..), Pv::Int(v)) => minimal_be(*v),
        (_, Pv::Int(v)) => (*v as i64).to_le_bytes().to_vec(),
        (Prim::Float, Pv::Float(v)) => (*v as f32).to_le_bytes().to_vec(),
        (_, Pv::Float(v)) => v.to_le_bytes().to_vec(),
        (_, Pv::Str(v)) => v.as_bytes().to_vec(),
    }
}

fn avro_value(prim: &Prim, value: &Pv) -> Av {
    match (prim, value) {
        (_, Pv::Bool(v)) => Av::Bool(*v),
        (Prim::Int | Prim::Date, Pv::Int(v)) => Av::Int(*v as i32),
        (Prim::Decimal(p, _), Pv::Int(v)) => {
            let width = decimal_width(*p);
            Av::Fixed(v.to_be_bytes()[16 - width..].to_vec())
        }
        (_, Pv::Int(v)) => Av::Long(*v as i64),
        (Prim::Float, Pv::Float(v)) => Av::Float(*v as f32),
        (_, Pv::Float(v)) => Av::Double(*v),
        (_, Pv::Str(v)) => Av::Str(v.clone()),
    }
}

fn avro_type(prim: &Prim, seen: &mut HashSet<String>) -> Result<Value, Error> {
    Ok(match prim {
        Prim::Bool => json!("boolean"),
        Prim::Int => json!("int"),
        Prim::Long => json!("long"),
        Prim::Float => json!("float"),
        Prim::Double => json!("double"),
        Prim::Date => json!({"type":"int","logicalType":"date"}),
        Prim::Time => json!({"type":"long","logicalType":"time-micros"}),
        Prim::Timestamp(utc) => {
            json!({"type":"long","logicalType":"timestamp-micros","adjust-to-utc":utc})
        }
        Prim::Str => json!("string"),
        Prim::Decimal(p, s) => {
            let name = format!("decimal_{p}_{s}");
            if seen.insert(name.clone()) {
                json!({"type":"fixed","name":name,"size":decimal_width(*p),
                    "logicalType":"decimal","precision":p,"scale":s})
            } else {
                json!(name)
            }
        }
        Prim::Uuid | Prim::Binary | Prim::Fixed(_) => {
            return Err(bad(format!("partition type {prim:?} is not supported")));
        }
    })
}

fn is_float(prim: &Prim) -> bool {
    matches!(prim, Prim::Float | Prim::Double)
}

struct PartitionField {
    id: i64,
    name: String,
    prim: Prim,
}

fn avro_name(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if out.is_empty() || out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

fn transform_name(text: &str) -> Result<String, Error> {
    let lower = text.trim().to_ascii_lowercase();
    for kind in ["bucket", "truncate"] {
        if let Some(rest) = lower.strip_prefix(kind) {
            let inner = rest
                .strip_prefix('[')
                .and_then(|r| r.strip_suffix(']'))
                .or_else(|| rest.strip_prefix('(').and_then(|r| r.strip_suffix(')')))
                .and_then(|r| r.trim().parse::<u32>().ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| bad(format!("invalid transform {text:?}")))?;
            return Ok(format!("{kind}[{inner}]"));
        }
    }
    match lower.as_str() {
        "identity" | "year" | "month" | "day" | "hour" => Ok(lower),
        _ => Err(bad(format!("unsupported transform {text:?}"))),
    }
}

fn result_type(transform: &str, source: &Prim) -> Result<Prim, Error> {
    let source_ok = match transform {
        "year" | "month" | "day" => matches!(source, Prim::Date | Prim::Timestamp(_)),
        "hour" => matches!(source, Prim::Timestamp(_)),
        t if t.starts_with("bucket") => matches!(
            source,
            Prim::Int
                | Prim::Long
                | Prim::Date
                | Prim::Time
                | Prim::Timestamp(_)
                | Prim::Str
                | Prim::Uuid
                | Prim::Binary
                | Prim::Fixed(_)
                | Prim::Decimal(..)
        ),
        t if t.starts_with("truncate") => {
            matches!(
                source,
                Prim::Int | Prim::Long | Prim::Str | Prim::Decimal(..)
            )
        }
        _ => true,
    };
    if !source_ok {
        return Err(bad(format!("{transform} does not apply to {source:?}")));
    }
    Ok(match transform {
        "day" => Prim::Date,
        "year" | "month" | "hour" => Prim::Int,
        t if t.starts_with("bucket") => Prim::Int,
        _ => source.clone(),
    })
}

fn partition_fields(
    spec: &Value,
    leaves: &HashMap<i64, Leaf>,
) -> Result<(i32, Vec<PartitionField>, Value), Error> {
    let spec_id = spec["spec-id"]
        .as_i64()
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| bad("partition spec without spec-id"))?;
    let raw = spec["fields"]
        .as_array()
        .ok_or_else(|| bad("partition spec without fields"))?;
    let mut fields = Vec::with_capacity(raw.len());
    let mut header = Vec::with_capacity(raw.len());
    let mut ids = HashSet::new();
    for field in raw {
        let source = field["source-id"]
            .as_i64()
            .ok_or_else(|| bad("partition field without source-id"))?;
        let id = field["field-id"]
            .as_i64()
            .filter(|id| *id >= 1000 && *id <= i64::from(i32::MAX) && ids.insert(*id))
            .ok_or_else(|| bad("partition field-id missing, duplicated, or below 1000"))?;
        let name = field["name"]
            .as_str()
            .ok_or_else(|| bad("partition field without name"))?;
        let transform = transform_name(
            field["transform"]
                .as_str()
                .ok_or_else(|| bad("partition field without transform"))?,
        )?;
        let leaf = leaves.get(&source).ok_or_else(|| {
            bad(format!(
                "partition source-id {source} is not a schema column"
            ))
        })?;
        let prim = result_type(&transform, &leaf.prim)?;
        header.push(json!({"source-id":source,"field-id":id,"name":name,"transform":transform}));
        fields.push(PartitionField {
            id,
            name: name.to_owned(),
            prim,
        });
    }
    Ok((spec_id, fields, Value::Array(header)))
}

fn field(name: &str, id: i64, ty: Value, optional: bool) -> Value {
    if optional {
        json!({"name":name,"type":["null",ty],"default":null,"field-id":id})
    } else {
        json!({"name":name,"type":ty,"field-id":id})
    }
}

fn map_type(key: i64, value: i64, value_type: &str) -> Value {
    json!({"type":"array","logicalType":"map","items":{"type":"record","name":format!("k{key}_v{value}"),
        "fields":[field("key", key, json!("int"), false), field("value", value, json!(value_type), false)]}})
}

fn entry_schema(partition: &[PartitionField]) -> Result<Value, Error> {
    let mut seen = HashSet::new();
    let mut names = HashSet::new();
    let mut fields = Vec::with_capacity(partition.len());
    for part in partition {
        let mut name = avro_name(&part.name);
        if !names.insert(name.clone()) {
            name = format!("{name}_{}", part.id);
            names.insert(name.clone());
        }
        fields.push(field(
            &name,
            part.id,
            avro_type(&part.prim, &mut seen)?,
            true,
        ));
    }
    let data_file = json!({"type":"record","name":"r2","fields":[
        field("content", 134, json!("int"), false),
        field("file_path", 100, json!("string"), false),
        field("file_format", 101, json!("string"), false),
        field("partition", 102, json!({"type":"record","name":"r102","fields":fields}), false),
        field("record_count", 103, json!("long"), false),
        field("file_size_in_bytes", 104, json!("long"), false),
        field("column_sizes", 108, map_type(117, 118, "long"), true),
        field("value_counts", 109, map_type(119, 120, "long"), true),
        field("null_value_counts", 110, map_type(121, 122, "long"), true),
        field("nan_value_counts", 137, map_type(138, 139, "long"), true),
        field("lower_bounds", 125, map_type(126, 127, "bytes"), true),
        field("upper_bounds", 128, map_type(129, 130, "bytes"), true),
        field("key_metadata", 131, json!("bytes"), true),
        field("split_offsets", 132, json!({"type":"array","items":"long","element-id":133}), true),
        field("equality_ids", 135, json!({"type":"array","items":"int","element-id":136}), true),
        field("sort_order_id", 140, json!("int"), true),
    ]});
    Ok(json!({"type":"record","name":"manifest_entry","fields":[
        field("status", 0, json!("int"), false),
        field("snapshot_id", 1, json!("long"), true),
        field("sequence_number", 3, json!("long"), true),
        field("file_sequence_number", 4, json!("long"), true),
        field("data_file", 2, data_file, false),
    ]}))
}

fn list_schema() -> Value {
    json!({"type":"record","name":"manifest_file","fields":[
        field("manifest_path", 500, json!("string"), false),
        field("manifest_length", 501, json!("long"), false),
        field("partition_spec_id", 502, json!("int"), false),
        field("content", 517, json!("int"), false),
        field("sequence_number", 515, json!("long"), false),
        field("min_sequence_number", 516, json!("long"), false),
        field("added_snapshot_id", 503, json!("long"), false),
        field("added_files_count", 504, json!("int"), false),
        field("existing_files_count", 505, json!("int"), false),
        field("deleted_files_count", 506, json!("int"), false),
        field("added_rows_count", 512, json!("long"), false),
        field("existing_rows_count", 513, json!("long"), false),
        field("deleted_rows_count", 514, json!("long"), false),
        field("partitions", 507, json!({"type":"array","element-id":508,"items":{"type":"record","name":"r508","fields":[
            field("contains_null", 509, json!("boolean"), false),
            field("contains_nan", 518, json!("boolean"), true),
            field("lower_bound", 510, json!("bytes"), true),
            field("upper_bound", 511, json!("bytes"), true),
        ]}}), true),
        field("key_metadata", 519, json!("bytes"), true),
    ]})
}

struct Entry<'a> {
    status: i32,
    sequence: i64,
    file: &'a Value,
    path: String,
    rows: i64,
    bytes: i64,
    partition: Vec<Option<Pv>>,
}

fn count(file: &Value, key: &str) -> Result<i64, Error> {
    file[key]
        .as_i64()
        .filter(|v| *v >= 0)
        .ok_or_else(|| bad(format!("file {key:?} is missing or negative")))
}

fn data_path(root_uri: &str, file: &Value) -> Result<String, Error> {
    let path = file["path"]
        .as_str()
        .ok_or_else(|| bad("file without path"))?;
    let clean = !path.is_empty()
        && !path.starts_with('/')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'/'));
    if !clean {
        return Err(bad(format!("unsafe data path {path:?}")));
    }
    Ok(format!("{root_uri}/{path}"))
}

fn entry<'a>(
    commit: &Commit<'_>,
    partition: &[PartitionField],
    file: &'a Value,
    status: i32,
    paths: &mut HashSet<String>,
) -> Result<Entry<'a>, Error> {
    let path = data_path(commit.root_uri, file)?;
    if !paths.insert(path.clone()) {
        return Err(bad(format!("duplicate data file {path}")));
    }
    let sequence = file["sequence"]
        .as_i64()
        .ok_or_else(|| bad("file without sequence"))?;
    let current = commit.version + 1;
    let limit = if status == STATUS_DELETED {
        current - 1
    } else {
        current
    };
    if sequence < 1 || sequence > limit {
        return Err(bad(format!("file sequence {sequence} outside 1..={limit}")));
    }
    let tuple = file["partition"]
        .as_array()
        .filter(|t| t.len() == partition.len())
        .ok_or_else(|| bad("file partition does not match the partition spec"))?;
    let partition = partition
        .iter()
        .zip(tuple)
        .map(|(part, value)| parse_partition(&part.prim, value))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Entry {
        status,
        sequence,
        file,
        path,
        rows: count(file, "rows")?,
        bytes: count(file, "bytes")?,
        partition,
    })
}

fn bound_bytes(leaf: &Leaf, class: &str, value: &Value) -> Option<Vec<u8>> {
    let unsigned = |v: &Value| v.as_u64().and_then(|u| i64::try_from(u).ok());
    let parsed = match (&leaf.prim, class) {
        (Prim::Bool, "bool") => Pv::Bool(value.as_bool()?),
        (Prim::Int | Prim::Long | Prim::Date | Prim::Time | Prim::Timestamp(_), "int" | "uint") => {
            Pv::Int(i128::from(value.as_i64().or_else(|| unsigned(value))?))
        }
        (Prim::Decimal(..), "decimal") => Pv::Int(value.as_str()?.parse().ok()?),
        (Prim::Float | Prim::Double, "float") => Pv::Float(value.as_f64()?),
        (Prim::Str, "utf8") => Pv::Str(value.as_str()?.to_owned()),
        (Prim::Binary | Prim::Uuid | Prim::Fixed(_), "hex") => {
            let bytes = from_hex(value.as_str()?)?;
            let width = match leaf.prim {
                Prim::Uuid => Some(16),
                Prim::Fixed(n) => Some(n),
                _ => None,
            };
            return width.is_none_or(|w| w == bytes.len()).then_some(bytes);
        }
        _ => return None,
    };
    let parsed = checked(&leaf.prim, parsed).ok()?;
    Some(single_value(&leaf.prim, &parsed))
}

fn from_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok())
        .collect()
}

#[derive(Default)]
struct Metrics {
    sizes: BTreeMap<i64, i64>,
    values: BTreeMap<i64, i64>,
    nulls: BTreeMap<i64, i64>,
    nans: BTreeMap<i64, i64>,
    lower: BTreeMap<i64, Vec<u8>>,
    upper: BTreeMap<i64, Vec<u8>>,
    offsets: Vec<i64>,
}

fn metrics_of(
    file: &Value,
    rows: i64,
    bytes: i64,
    leaves: &HashMap<i64, Leaf>,
) -> Result<Metrics, Error> {
    let mut out = Metrics::default();
    let metrics = &file["metrics"];
    if metrics.is_null() {
        return Ok(out);
    }
    if metrics["rows"].as_i64() != Some(rows) {
        return Err(bad("file metrics row count differs from the receipt"));
    }
    if let Some(offsets) = metrics["offsets"].as_array() {
        for offset in offsets {
            let offset = offset
                .as_i64()
                .filter(|o| *o >= 0 && *o < bytes)
                .ok_or_else(|| bad("row group offset outside the file"))?;
            if out.offsets.last().is_some_and(|last| *last >= offset) {
                return Err(bad("row group offsets are not strictly ascending"));
            }
            out.offsets.push(offset);
        }
    }
    let Some(columns) = metrics["columns"].as_array() else {
        return Ok(out);
    };
    for column in columns {
        let Some(id) = column["id"].as_i64() else {
            continue;
        };
        let Some(leaf) = leaves.get(&id) else {
            continue;
        };
        let counter = |key: &str, into: &mut BTreeMap<i64, i64>| {
            if let Some(v) = column[key].as_i64().filter(|v| *v >= 0) {
                into.insert(id, v);
            }
        };
        counter("compressed_size", &mut out.sizes);
        counter("values", &mut out.values);
        counter("nulls", &mut out.nulls);
        if is_float(&leaf.prim) {
            counter("nans", &mut out.nans);
        }
        if !leaf.bounded {
            continue;
        }
        let class = column["bound_type"].as_str().unwrap_or("none");
        if let Some(bytes) = bound_bytes(leaf, class, &column["min"]) {
            out.lower.insert(id, bytes);
        }
        if let Some(bytes) = bound_bytes(leaf, class, &column["max"]) {
            out.upper.insert(id, bytes);
        }
    }
    Ok(out)
}

fn int_map<T: Copy>(map: &BTreeMap<i64, T>, make: impl Fn(T) -> Av) -> Av {
    Av::opt((!map.is_empty()).then(|| {
        Av::Array(
            map.iter()
                .map(|(k, v)| Av::Record(vec![Av::Int(*k as i32), make(*v)]))
                .collect(),
        )
    }))
}

fn bytes_map(map: &BTreeMap<i64, Vec<u8>>) -> Av {
    Av::opt((!map.is_empty()).then(|| {
        Av::Array(
            map.iter()
                .map(|(k, v)| Av::Record(vec![Av::Int(*k as i32), Av::Bytes(v.clone())]))
                .collect(),
        )
    }))
}

fn entry_record(
    item: &Entry<'_>,
    partition: &[PartitionField],
    leaves: &HashMap<i64, Leaf>,
    snapshot: i64,
    sort_id: i32,
) -> Result<Av, Error> {
    let metrics = metrics_of(item.file, item.rows, item.bytes, leaves)?;
    let tuple = partition
        .iter()
        .zip(&item.partition)
        .map(|(part, value)| Av::opt(value.as_ref().map(|v| avro_value(&part.prim, v))))
        .collect();
    let offsets = Av::opt(
        (!metrics.offsets.is_empty())
            .then(|| Av::Array(metrics.offsets.iter().map(|o| Av::Long(*o)).collect())),
    );
    let data_file = Av::Record(vec![
        Av::Int(0),
        Av::Str(item.path.clone()),
        Av::Str("PARQUET".to_owned()),
        Av::Record(tuple),
        Av::Long(item.rows),
        Av::Long(item.bytes),
        int_map(&metrics.sizes, Av::Long),
        int_map(&metrics.values, Av::Long),
        int_map(&metrics.nulls, Av::Long),
        int_map(&metrics.nans, Av::Long),
        bytes_map(&metrics.lower),
        bytes_map(&metrics.upper),
        Av::none(),
        offsets,
        Av::none(),
        Av::Int(sort_id).some(),
    ]);
    let (entry_snapshot, sequence, file_sequence) = match item.status {
        STATUS_ADDED => (snapshot, Av::none(), Av::none()),
        STATUS_EXISTING => (
            item.sequence,
            Av::Long(item.sequence).some(),
            Av::Long(item.sequence).some(),
        ),
        _ => (
            snapshot,
            Av::Long(item.sequence).some(),
            Av::Long(item.sequence).some(),
        ),
    };
    Ok(Av::Record(vec![
        Av::Int(item.status),
        Av::Long(entry_snapshot).some(),
        sequence,
        file_sequence,
        data_file,
    ]))
}

#[derive(Default)]
struct Summary {
    nulls: bool,
    lower: Option<Pv>,
    upper: Option<Pv>,
}

fn summarize(partition: &[PartitionField], entries: &[Entry<'_>]) -> Av {
    let mut sums: Vec<Summary> = partition.iter().map(|_| Summary::default()).collect();
    for item in entries {
        for (sum, value) in sums.iter_mut().zip(&item.partition) {
            match value {
                None => sum.nulls = true,
                Some(v) => {
                    if sum.lower.as_ref().is_none_or(|l| compare(v, l).is_lt()) {
                        sum.lower = Some(v.clone());
                    }
                    if sum.upper.as_ref().is_none_or(|u| compare(v, u).is_gt()) {
                        sum.upper = Some(v.clone());
                    }
                }
            }
        }
    }
    Av::Array(
        partition
            .iter()
            .zip(&sums)
            .map(|(part, sum)| {
                let bytes = |v: &Option<Pv>| {
                    Av::opt(v.as_ref().map(|v| Av::Bytes(single_value(&part.prim, v))))
                };
                Av::Record(vec![
                    Av::Bool(sum.nulls),
                    Av::opt(is_float(&part.prim).then_some(Av::Bool(false))),
                    bytes(&sum.lower),
                    bytes(&sum.upper),
                ])
            })
            .collect(),
    )
    .some()
}

pub(super) fn encode(
    commit: &Commit<'_>,
    spec: &Value,
    sort_id: i32,
    manifest_uri: &str,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    if commit.version < 0 {
        return Err(bad("commit version must not be negative"));
    }
    let snapshot = commit.version + 1;
    let schema = &commit.contract["schema"];
    let leaves = leaves_of(schema)?;
    let schema_id = schema["schema-id"]
        .as_i64()
        .ok_or_else(|| bad("contract schema without schema-id"))?;
    let (spec_id, partition, spec_header) = partition_fields(spec, &leaves)?;

    let mut paths = HashSet::new();
    let mut entries = Vec::with_capacity(commit.files.len() + commit.removed.len());
    for file in commit.files {
        let status = if file["sequence"].as_i64() == Some(snapshot) {
            STATUS_ADDED
        } else {
            STATUS_EXISTING
        };
        entries.push(entry(commit, &partition, file, status, &mut paths)?);
    }
    for file in commit.removed {
        entries.push(entry(commit, &partition, file, STATUS_DELETED, &mut paths)?);
    }

    let records = entries
        .iter()
        .map(|item| entry_record(item, &partition, &leaves, snapshot, sort_id))
        .collect::<Result<Vec<_>, _>>()?;
    let manifest = container(
        &entry_schema(&partition)?,
        &[
            ("schema", schema.to_string().into_bytes()),
            ("schema-id", schema_id.to_string().into_bytes()),
            ("partition-spec", spec_header.to_string().into_bytes()),
            ("partition-spec-id", spec_id.to_string().into_bytes()),
            ("format-version", b"2".to_vec()),
            ("content", b"data".to_vec()),
        ],
        &records,
        sync_marker(commit.token, "manifest"),
    );

    let tally = |status: i32| {
        entries
            .iter()
            .filter(|e| e.status == status)
            .fold((0i32, 0i64), |(n, rows), e| (n + 1, rows + e.rows))
    };
    let (added, added_rows) = tally(STATUS_ADDED);
    let (existing, existing_rows) = tally(STATUS_EXISTING);
    let (deleted, deleted_rows) = tally(STATUS_DELETED);
    let minimum = entries
        .iter()
        .filter(|e| e.status != STATUS_DELETED)
        .map(|e| e.sequence)
        .min()
        .unwrap_or(snapshot);
    let listed = Av::Record(vec![
        Av::Str(manifest_uri.to_owned()),
        Av::Long(manifest.len() as i64),
        Av::Int(spec_id),
        Av::Int(0),
        Av::Long(snapshot),
        Av::Long(minimum),
        Av::Long(snapshot),
        Av::Int(added),
        Av::Int(existing),
        Av::Int(deleted),
        Av::Long(added_rows),
        Av::Long(existing_rows),
        Av::Long(deleted_rows),
        summarize(&partition, &entries),
        Av::none(),
    ]);
    let parent = if commit.version == 0 {
        "null".to_owned()
    } else {
        commit.version.to_string()
    };
    let list = container(
        &list_schema(),
        &[
            ("snapshot-id", snapshot.to_string().into_bytes()),
            ("parent-snapshot-id", parent.into_bytes()),
            ("sequence-number", snapshot.to_string().into_bytes()),
            ("format-version", b"2".to_vec()),
        ],
        &[listed],
        sync_marker(commit.token, "list"),
    );
    Ok((manifest, list))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Reader<'a>(&'a [u8]);

    impl Reader<'_> {
        fn take(&mut self, n: usize) -> Vec<u8> {
            let (head, rest) = self.0.split_at(n);
            self.0 = rest;
            head.to_vec()
        }

        fn long(&mut self) -> i64 {
            let (mut shift, mut acc) = (0, 0u64);
            loop {
                let byte = self.take(1)[0];
                acc |= u64::from(byte & 0x7f) << shift;
                if byte & 0x80 == 0 {
                    return ((acc >> 1) as i64) ^ -((acc & 1) as i64);
                }
                shift += 7;
            }
        }
    }

    fn decode(schema: &Value, names: &mut HashMap<String, Value>, r: &mut Reader) -> Value {
        match schema {
            Value::String(name) => match name.as_str() {
                "null" => Value::Null,
                "boolean" => json!(r.take(1)[0] == 1),
                "int" | "long" => json!(r.long()),
                "float" => json!(f32::from_le_bytes(r.take(4).try_into().unwrap())),
                "double" => json!(f64::from_le_bytes(r.take(8).try_into().unwrap())),
                "string" => {
                    let n = r.long() as usize;
                    json!(String::from_utf8(r.take(n)).unwrap())
                }
                "bytes" => {
                    let n = r.long() as usize;
                    json!(r.take(n))
                }
                other => {
                    let named = names[other].clone();
                    decode(&named, names, r)
                }
            },
            Value::Array(branches) => {
                let index = r.long() as usize;
                decode(&branches[index], names, r)
            }
            Value::Object(map) => match map["type"].as_str().unwrap() {
                "record" => {
                    let mut out = serde_json::Map::new();
                    for f in map["fields"].as_array().unwrap() {
                        out.insert(
                            f["name"].as_str().unwrap().into(),
                            decode(&f["type"], names, r),
                        );
                    }
                    Value::Object(out)
                }
                "fixed" => {
                    names.insert(map["name"].as_str().unwrap().into(), schema.clone());
                    json!(r.take(map["size"].as_u64().unwrap() as usize))
                }
                "array" => {
                    let mut items = Vec::new();
                    loop {
                        let n = r.long();
                        if n == 0 {
                            return Value::Array(items);
                        }
                        for _ in 0..n {
                            items.push(decode(&map["items"], names, r));
                        }
                    }
                }
                _ => decode(&map["type"], names, r),
            },
            _ => unreachable!(),
        }
    }

    fn open(bytes: &[u8]) -> (HashMap<String, Vec<u8>>, Vec<Value>) {
        let mut r = Reader(bytes);
        assert_eq!(r.take(4), b"Obj\x01");
        let mut meta = HashMap::new();
        loop {
            let n = r.long();
            if n == 0 {
                break;
            }
            for _ in 0..n {
                let k = r.long() as usize;
                let key = String::from_utf8(r.take(k)).unwrap();
                let v = r.long() as usize;
                meta.insert(key, r.take(v));
            }
        }
        let sync = r.take(16);
        let schema: Value = serde_json::from_slice(&meta["avro.schema"]).unwrap();
        let mut records = Vec::new();
        let mut names = HashMap::new();
        while !r.0.is_empty() {
            let n = r.long();
            let size = r.long() as usize;
            let body = r.take(size);
            let mut inner = Reader(&body);
            for _ in 0..n {
                records.push(decode(&schema, &mut names, &mut inner));
            }
            assert!(inner.0.is_empty());
            assert_eq!(r.take(16), sync);
        }
        (meta, records)
    }

    fn schema() -> Value {
        json!({"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"k","required":true,"type":"long"},
            {"id":2,"name":"price","required":false,"type":"decimal(15, 2)"},
            {"id":3,"name":"s","required":false,"type":"string"},
            {"id":4,"name":"d","required":false,"type":"date"},
            {"id":5,"name":"f","required":false,"type":"double"},
            {"id":6,"name":"tags","required":false,"type":{"type":"list","element-id":7,"element":"long","element-required":false}}
        ]})
    }

    fn spec() -> Value {
        json!({"spec-id":0,"fields":[
            {"source-id":2,"field-id":1000,"name":"price","transform":"identity"},
            {"source-id":4,"field-id":1001,"name":"d_month","transform":"month"},
            {"source-id":1,"field-id":1002,"name":"k_bucket","transform":"bucket(4)"},
            {"source-id":4,"field-id":1003,"name":"d_day","transform":"day"}
        ]})
    }

    fn file(path: &str, sequence: i64, price: Value) -> Value {
        json!({"name":"x","ordinal":1,"rows":10,"bytes":1000,"modified_ms":0,"sha256":"00",
        "path":path,"sequence":sequence,"partition":[price, 5, 2, 17],
        "metrics":{"rows":10,"offsets":[4,500],"groups":[5,5],"columns":[
            {"path":["k"],"id":1,"compressed_size":50,"values":10,"nulls":0,"bound_type":"int","min":-3,"max":9},
            {"path":["price"],"id":2,"compressed_size":40,"values":10,"nulls":2,"bound_type":"decimal","min":"-150","max":"12345"},
            {"path":["s"],"id":3,"compressed_size":40,"values":10,"nulls":0,"bound_type":"utf8","min":"a","max":"z"},
            {"path":["f"],"id":5,"compressed_size":40,"values":10,"nulls":0,"nans":1,"bound_type":"float","min":-0.0,"max":2.5},
            {"path":["tags","list","element"],"id":7,"compressed_size":9,"values":30,"nulls":1,"bound_type":"int","min":1,"max":2},
            {"path":["ghost"],"id":99,"compressed_size":1,"values":1}
        ]}})
    }

    fn commit<'a>(
        contract: &'a Value,
        files: &'a [Value],
        removed: &'a [Value],
        version: i64,
    ) -> Commit<'a> {
        Commit {
            contract,
            files,
            removed,
            root_uri: "file:///tmp/t%20x",
            uuid: "u",
            version,
            timestamp_ms: 0,
            token: "0123456789abcdef0123456789abcdef",
        }
    }

    #[test]
    fn manifest_round_trips_added_existing_and_deleted_entries() {
        let contract = json!({"schema": schema()});
        let files = [
            file("data-a/part-00000001.parquet", 3, json!("12.50")),
            file("data-b/part-00000001.parquet", 1, Value::Null),
        ];
        let removed = [file("data-c/part-00000001.parquet", 2, json!("-0.01"))];
        let c = commit(&contract, &files, &removed, 2);
        let (manifest, list) = encode(&c, &spec(), 0, "file:///m.avro").unwrap();

        let (meta, entries) = open(&manifest);
        assert_eq!(meta["avro.codec"], b"null");
        assert_eq!(meta["format-version"], b"2");
        assert_eq!(meta["content"], b"data");
        assert_eq!(meta["partition-spec-id"], b"0");
        let header: Value = serde_json::from_slice(&meta["partition-spec"]).unwrap();
        assert_eq!(header[2]["transform"], "bucket[4]");
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["status"], 1);
        assert_eq!(entries[0]["snapshot_id"], 3);
        assert_eq!(entries[0]["sequence_number"], Value::Null);
        assert_eq!(entries[1]["status"], 0);
        assert_eq!(entries[1]["snapshot_id"], 1);
        assert_eq!(entries[1]["sequence_number"], 1);
        assert_eq!(entries[1]["file_sequence_number"], 1);
        assert_eq!(entries[2]["status"], 2);
        assert_eq!(entries[2]["snapshot_id"], 3);
        assert_eq!(entries[2]["sequence_number"], 2);

        let data = &entries[0]["data_file"];
        assert_eq!(
            data["file_path"],
            "file:///tmp/t%20x/data-a/part-00000001.parquet"
        );
        assert_eq!(data["split_offsets"], json!([4, 500]));
        assert_eq!(data["sort_order_id"], 0);
        assert_eq!(data["partition"]["price"], json!([0, 0, 0, 0, 0, 4, 226]));
        assert_eq!(data["partition"]["d_month"], 5);
        assert_eq!(entries[1]["data_file"]["partition"]["price"], Value::Null);
        assert_eq!(
            entries[2]["data_file"]["partition"]["price"],
            json!([255, 255, 255, 255, 255, 255, 255])
        );
        let find = |map: &Value, id: i64| {
            map.as_array()
                .unwrap()
                .iter()
                .find(|e| e["key"] == id)
                .map(|e| e["value"].clone())
        };
        assert_eq!(
            find(&data["lower_bounds"], 1),
            Some(json!((-3i64).to_le_bytes().to_vec()))
        );
        assert_eq!(find(&data["upper_bounds"], 2), Some(json!([48, 57])));
        assert_eq!(find(&data["lower_bounds"], 2), Some(json!([255, 106])));
        assert_eq!(find(&data["lower_bounds"], 3), Some(json!([97])));
        assert_eq!(
            find(&data["lower_bounds"], 5),
            Some(json!((-0.0f64).to_le_bytes().to_vec()))
        );
        assert_eq!(find(&data["nan_value_counts"], 5), Some(json!(1)));
        assert_eq!(find(&data["lower_bounds"], 7), None);
        assert_eq!(find(&data["value_counts"], 7), Some(json!(30)));
        assert_eq!(find(&data["value_counts"], 99), None);

        let (meta, listed) = open(&list);
        assert_eq!(meta["snapshot-id"], b"3");
        assert_eq!(meta["parent-snapshot-id"], b"2");
        assert_eq!(meta["sequence-number"], b"3");
        let m = &listed[0];
        assert_eq!(m["manifest_length"], manifest.len());
        assert_eq!(m["sequence_number"], 3);
        assert_eq!(m["min_sequence_number"], 1);
        assert_eq!(m["added_files_count"], 1);
        assert_eq!(m["existing_files_count"], 1);
        assert_eq!(m["deleted_files_count"], 1);
        assert_eq!(m["added_rows_count"], 10);
        let sums = m["partitions"].as_array().unwrap();
        assert_eq!(sums.len(), 4);
        assert_eq!(sums[0]["contains_null"], true);
        assert_eq!(sums[0]["lower_bound"], json!([255]));
        assert_eq!(sums[0]["upper_bound"], json!([4, 226]));
        assert_eq!(sums[0]["contains_nan"], Value::Null);
    }

    #[test]
    fn zero_files_produce_an_empty_manifest_and_a_null_parent() {
        let contract = json!({"schema": schema()});
        let c = commit(&contract, &[], &[], 0);
        let unpartitioned = json!({"spec-id":0,"fields":[]});
        let (manifest, list) = encode(&c, &unpartitioned, 0, "file:///m.avro").unwrap();
        assert!(open(&manifest).1.is_empty());
        let (meta, listed) = open(&list);
        assert_eq!(meta["parent-snapshot-id"], b"null");
        assert_eq!(listed[0]["min_sequence_number"], 1);
        assert_eq!(listed[0]["added_files_count"], 0);
        assert_eq!(listed[0]["partitions"], json!([]));
    }

    #[test]
    fn malformed_receipts_are_rejected() {
        let contract = json!({"schema": schema()});
        let ok = file("data-a/part-00000001.parquet", 1, Value::Null);
        let run = |files: Vec<Value>, removed: Vec<Value>| {
            encode(&commit(&contract, &files, &removed, 0), &spec(), 0, "u").is_err()
        };
        assert!(!run(vec![ok.clone()], vec![]));
        assert!(run(vec![ok.clone(), ok.clone()], vec![]));
        assert!(run(vec![ok.clone()], vec![ok.clone()]));
        let mut future = ok.clone();
        future["sequence"] = json!(2);
        assert!(run(vec![future], vec![]));
        let mut escaped = ok.clone();
        escaped["path"] = json!("../x.parquet");
        assert!(run(vec![escaped], vec![]));
        let mut short = ok.clone();
        short["partition"] = json!([null]);
        assert!(run(vec![short], vec![]));
        let mut wrong = ok.clone();
        wrong["partition"] = json!(["x", 5, 2, 17]);
        assert!(run(vec![wrong], vec![]));
        let mut rows = ok.clone();
        rows["rows"] = json!(11);
        assert!(run(vec![rows], vec![]));
        let mut offsets = ok;
        offsets["metrics"]["offsets"] = json!([500, 4]);
        assert!(run(vec![offsets], vec![]));
    }

    #[test]
    fn decimal_encodings_are_minimal_and_sign_extended() {
        assert_eq!(minimal_be(0), vec![0]);
        assert_eq!(minimal_be(-1), vec![0xff]);
        assert_eq!(minimal_be(127), vec![0x7f]);
        assert_eq!(minimal_be(128), vec![0, 0x80]);
        assert_eq!(minimal_be(-129), vec![0xff, 0x7f]);
        assert_eq!(minimal_be(i128::MIN).len(), 16);
        let widths: Vec<usize> = [1, 2, 4, 9, 15, 18, 19, 38].map(decimal_width).into();
        assert_eq!(widths, vec![1, 1, 2, 4, 7, 8, 9, 16]);
        assert_eq!(parse_decimal("-0.01", 2), Some(-1));
        assert_eq!(parse_decimal("1.5", 2), None);
    }
}
