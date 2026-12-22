use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::{Value, json};

use crate::Error;
use crate::layout::{PartitionKey, PartitionTransform};

const DECIMAL_MAX_PRECISION: u8 = 38;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Table {
    Iceberg,
    Delta,
}

#[derive(Debug, Clone)]
pub struct PhysicalSchema {
    pub schema: SchemaRef,
    pub logical: Value,
    source: SchemaRef,
    columns: Vec<(usize, DataType)>,
}

pub fn plan(
    schema: &Schema,
    keys: &[PartitionKey],
    iceberg: bool,
) -> Result<PhysicalSchema, Error> {
    let table = if iceberg {
        Table::Iceberg
    } else {
        Table::Delta
    };
    if schema.fields().is_empty() {
        return Err(invalid("a table schema needs at least one column"));
    }
    let mut names = HashSet::new();
    for field in schema.fields() {
        if !names.insert(field.name().as_str()) {
            return Err(invalid(format!("duplicate column {:?}", field.name())));
        }
    }
    let mut partitioned = HashSet::new();
    for key in keys {
        let Some((_, field)) = schema.fields().find(&key.column) else {
            return Err(invalid(format!(
                "partition column {:?} is not in the schema",
                key.column
            )));
        };
        if !is_primitive(field.data_type()) {
            return Err(invalid(format!(
                "partition column {:?} must be a primitive type, got {}",
                key.column,
                field.data_type()
            )));
        }
        if table == Table::Delta && key.transform != PartitionTransform::Identity {
            return Err(invalid(format!(
                "delta partitions are identity columns; {:?} uses {:?}",
                key.column, key.transform
            )));
        }
        if table == Table::Delta && !partitioned.insert(key.column.as_str()) {
            return Err(invalid(format!(
                "duplicate partition column {:?}",
                key.column
            )));
        }
    }

    let mut next_id = 1;
    let converted = convert_fields(schema.fields(), table, &mut next_id)?;
    let logical = match table {
        Table::Iceberg => json!({
            "type": "struct",
            "schema-id": 0,
            "fields": converted.json,
        }),
        Table::Delta => json!({
            "type": "struct",
            "fields": converted.json,
        }),
    };

    let mut physical_fields = Vec::with_capacity(converted.fields.len());
    let mut columns = Vec::with_capacity(converted.fields.len());
    for (index, field) in converted.fields.into_iter().enumerate() {
        if table == Table::Delta && partitioned.contains(field.name().as_str()) {
            continue;
        }
        columns.push((index, field.data_type().clone()));
        physical_fields.push(field);
    }
    if physical_fields.is_empty() {
        return Err(invalid(
            "every column is a partition column, leaving no data columns to store",
        ));
    }
    let physical = Schema::new_with_metadata(physical_fields, schema.metadata().clone());
    Ok(PhysicalSchema {
        schema: Arc::new(physical),
        logical,
        source: Arc::new(schema.clone()),
        columns,
    })
}

impl PhysicalSchema {
    pub fn project(&self, batch: &RecordBatch) -> Result<RecordBatch, Error> {
        let incoming = batch.schema_ref();
        if incoming.fields().len() != self.source.fields().len()
            || incoming
                .fields()
                .iter()
                .zip(self.source.fields())
                .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
        {
            return Err(Error::Encode(
                "batch schema does not match the planned schema".to_owned(),
            ));
        }
        let arrays = self
            .columns
            .iter()
            .map(|(index, target)| convert_array(batch.column(*index), target))
            .collect::<Result<Vec<_>, Error>>()?;
        RecordBatch::try_new(self.schema.clone(), arrays)
            .map_err(|error| Error::Encode(error.to_string()))
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidLayout(message.into())
}

fn is_primitive(data_type: &DataType) -> bool {
    !matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Struct(_)
            | DataType::Map(..)
    )
}

struct Converted {
    fields: Vec<FieldRef>,
    json: Vec<Value>,
}

fn convert_fields(fields: &Fields, table: Table, next_id: &mut i32) -> Result<Converted, Error> {
    if fields.is_empty() {
        return Err(invalid("a struct type needs at least one field"));
    }
    let first_id = *next_id;
    if table == Table::Iceberg {
        *next_id += fields.len() as i32;
    }
    let mut out = Vec::with_capacity(fields.len());
    let mut json = Vec::with_capacity(fields.len());
    for (offset, field) in fields.iter().enumerate() {
        let id = first_id + offset as i32;
        let (data_type, type_json) = convert_type(field.data_type(), table, next_id, field.name())?;
        let (built, entry) = match table {
            Table::Iceberg => (
                with_id(field, data_type, id, field.name()),
                json!({
                    "id": id,
                    "name": field.name(),
                    "required": !field.is_nullable(),
                    "type": type_json,
                }),
            ),
            Table::Delta => (
                rebuild(field, data_type),
                json!({
                    "name": field.name(),
                    "type": type_json,
                    "nullable": field.is_nullable(),
                    "metadata": {},
                }),
            ),
        };
        out.push(built);
        json.push(entry);
    }
    Ok(Converted { fields: out, json })
}

fn rebuild(field: &FieldRef, data_type: DataType) -> FieldRef {
    if field.data_type() == &data_type {
        field.clone()
    } else {
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    }
}

fn with_id(field: &Field, data_type: DataType, id: i32, name: &str) -> FieldRef {
    let mut metadata: HashMap<String, String> = field
        .metadata()
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
    Arc::new(Field::new(name, data_type, field.is_nullable()).with_metadata(metadata))
}

fn unsupported(data_type: &DataType, table: Table, name: &str) -> Error {
    let target = match table {
        Table::Iceberg => "iceberg",
        Table::Delta => "delta",
    };
    invalid(format!(
        "column {name:?} has type {data_type}, which {target} tables cannot store"
    ))
}

fn convert_type(
    data_type: &DataType,
    table: Table,
    next_id: &mut i32,
    name: &str,
) -> Result<(DataType, Value), Error> {
    let iceberg = table == Table::Iceberg;
    let simple = |physical: DataType, iceberg_name: &str, delta_name: &str| {
        Ok((
            physical,
            Value::String(if iceberg { iceberg_name } else { delta_name }.to_owned()),
        ))
    };
    match data_type {
        DataType::Boolean => simple(DataType::Boolean, "boolean", "boolean"),
        DataType::Int8 if iceberg => simple(DataType::Int32, "int", "integer"),
        DataType::Int16 if iceberg => simple(DataType::Int32, "int", "integer"),
        DataType::Int8 => simple(DataType::Int8, "int", "byte"),
        DataType::Int16 => simple(DataType::Int16, "int", "short"),
        DataType::Int32 => simple(DataType::Int32, "int", "integer"),
        DataType::Int64 => simple(DataType::Int64, "long", "long"),
        DataType::UInt8 if iceberg => simple(DataType::Int32, "int", "integer"),
        DataType::UInt8 => simple(DataType::Int16, "int", "short"),
        DataType::UInt16 => simple(DataType::Int32, "int", "integer"),
        DataType::UInt32 => simple(DataType::Int64, "long", "long"),
        DataType::Float32 => simple(DataType::Float32, "float", "float"),
        DataType::Float64 => simple(DataType::Float64, "double", "double"),
        DataType::Decimal128(precision, scale) => {
            if *precision == 0 || *precision > DECIMAL_MAX_PRECISION || *scale < 0 {
                return Err(unsupported(data_type, table, name));
            }
            if i16::from(*scale) > i16::from(*precision) {
                return Err(unsupported(data_type, table, name));
            }
            let text = format!("decimal({precision}, {scale})");
            Ok((
                data_type.clone(),
                Value::String(if iceberg {
                    text
                } else {
                    format!("decimal({precision},{scale})")
                }),
            ))
        }
        DataType::Date32 | DataType::Date64 => simple(DataType::Date32, "date", "date"),
        DataType::Time32(_) | DataType::Time64(TimeUnit::Microsecond) if iceberg => {
            simple(DataType::Time64(TimeUnit::Microsecond), "time", "time")
        }
        DataType::Timestamp(unit, zone) => {
            if *unit == TimeUnit::Nanosecond {
                return Err(unsupported(data_type, table, name));
            }
            let physical = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
            match (zone.is_some(), iceberg) {
                (true, true) => Ok((physical, Value::String("timestamptz".to_owned()))),
                (false, true) => Ok((physical, Value::String("timestamp".to_owned()))),
                (true, false) => Ok((physical, Value::String("timestamp".to_owned()))),
                (false, false) => Ok((physical, Value::String("timestamp_ntz".to_owned()))),
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 => simple(data_type.clone(), "string", "string"),
        DataType::Utf8View => simple(DataType::Utf8, "string", "string"),
        DataType::Binary | DataType::LargeBinary => simple(data_type.clone(), "binary", "binary"),
        DataType::BinaryView => simple(DataType::Binary, "binary", "binary"),
        DataType::FixedSizeBinary(width) => {
            if *width <= 0 {
                return Err(unsupported(data_type, table, name));
            }
            Ok((
                data_type.clone(),
                Value::String(if iceberg {
                    format!("fixed[{width}]")
                } else {
                    "binary".to_owned()
                }),
            ))
        }
        DataType::Dictionary(_, value) => convert_type(value, table, next_id, name),
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            let (element, element_json) = convert_element(item, table, next_id, name)?;
            let physical = match data_type {
                DataType::List(_) => DataType::List(element),
                DataType::LargeList(_) => DataType::LargeList(element),
                DataType::FixedSizeList(_, width) => {
                    if *width <= 0 {
                        return Err(unsupported(data_type, table, name));
                    }
                    DataType::FixedSizeList(element, *width)
                }
                _ => unreachable!("matched list types"),
            };
            Ok((physical, element_json))
        }
        DataType::Struct(fields) => {
            let converted = convert_fields(fields, table, next_id)?;
            Ok((
                DataType::Struct(converted.fields.into()),
                json!({"type": "struct", "fields": converted.json}),
            ))
        }
        DataType::Map(entries, sorted) => convert_map(entries, *sorted, table, next_id, name),
        _ => Err(unsupported(data_type, table, name)),
    }
}

fn convert_element(
    item: &FieldRef,
    table: Table,
    next_id: &mut i32,
    name: &str,
) -> Result<(FieldRef, Value), Error> {
    match table {
        Table::Iceberg => {
            let id = *next_id;
            *next_id += 1;
            let (data_type, type_json) = convert_type(item.data_type(), table, next_id, name)?;
            Ok((
                with_id(item, data_type, id, "element"),
                json!({
                    "type": "list",
                    "element-id": id,
                    "element": type_json,
                    "element-required": !item.is_nullable(),
                }),
            ))
        }
        Table::Delta => {
            let (data_type, type_json) = convert_type(item.data_type(), table, next_id, name)?;
            Ok((
                rebuild(item, data_type),
                json!({
                    "type": "array",
                    "elementType": type_json,
                    "containsNull": item.is_nullable(),
                }),
            ))
        }
    }
}

fn convert_map(
    entries: &FieldRef,
    sorted: bool,
    table: Table,
    next_id: &mut i32,
    name: &str,
) -> Result<(DataType, Value), Error> {
    let DataType::Struct(pair) = entries.data_type() else {
        return Err(invalid(format!("column {name:?} has a malformed map")));
    };
    let [key, value] = pair.as_ref() else {
        return Err(invalid(format!("column {name:?} has a malformed map")));
    };
    if key.is_nullable() {
        return Err(invalid(format!("column {name:?} has nullable map keys")));
    }
    let (key_id, value_id) = if table == Table::Iceberg {
        let ids = (*next_id, *next_id + 1);
        *next_id += 2;
        ids
    } else {
        (0, 0)
    };
    let (key_type, key_json) = convert_type(key.data_type(), table, next_id, name)?;
    let (value_type, value_json) = convert_type(value.data_type(), table, next_id, name)?;
    let (key_field, value_field, entries_field, json_type) = match table {
        Table::Iceberg => (
            with_id(key, key_type, key_id, "key"),
            with_id(value, value_type, value_id, "value"),
            Arc::new(Field::new("key_value", DataType::Null, false)),
            json!({
                "type": "map",
                "key-id": key_id,
                "key": key_json,
                "value-id": value_id,
                "value": value_json,
                "value-required": !value.is_nullable(),
            }),
        ),
        Table::Delta => (
            rebuild(key, key_type),
            rebuild(value, value_type),
            entries.clone(),
            json!({
                "type": "map",
                "keyType": key_json,
                "valueType": value_json,
                "valueContainsNull": value.is_nullable(),
            }),
        ),
    };
    let pair_type = DataType::Struct(vec![key_field, value_field].into());
    let entries_field = Arc::new(entries_field.as_ref().clone().with_data_type(pair_type));
    Ok((DataType::Map(entries_field, sorted), json_type))
}

fn convert_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef, Error> {
    if array.data_type() == target {
        return Ok(array.clone());
    }
    let encode = |error: arrow::error::ArrowError| Error::Encode(error.to_string());
    match (array.data_type(), target) {
        (DataType::List(_), DataType::List(field)) => {
            let list = array.as_any().downcast_ref::<ListArray>().expect("list");
            let values = convert_array(list.values(), field.data_type())?;
            Ok(Arc::new(
                ListArray::try_new(
                    field.clone(),
                    list.offsets().clone(),
                    values,
                    list.nulls().cloned(),
                )
                .map_err(encode)?,
            ))
        }
        (DataType::LargeList(_), DataType::LargeList(field)) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("large list");
            let values = convert_array(list.values(), field.data_type())?;
            Ok(Arc::new(
                LargeListArray::try_new(
                    field.clone(),
                    list.offsets().clone(),
                    values,
                    list.nulls().cloned(),
                )
                .map_err(encode)?,
            ))
        }
        (DataType::FixedSizeList(..), DataType::FixedSizeList(field, width)) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("fixed size list");
            let values = convert_array(list.values(), field.data_type())?;
            Ok(Arc::new(
                FixedSizeListArray::try_new(field.clone(), *width, values, list.nulls().cloned())
                    .map_err(encode)?,
            ))
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let structure = array
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("struct");
            let children = structure
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(child, field)| convert_array(child, field.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(
                StructArray::try_new(fields.clone(), children, structure.nulls().cloned())
                    .map_err(encode)?,
            ))
        }
        (DataType::Map(..), DataType::Map(field, sorted)) => {
            let map = array.as_any().downcast_ref::<MapArray>().expect("map");
            let entries = convert_array(
                &(Arc::new(map.entries().clone()) as ArrayRef),
                field.data_type(),
            )?;
            let entries = entries
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("map entries")
                .clone();
            Ok(Arc::new(
                MapArray::try_new(
                    field.clone(),
                    map.offsets().clone(),
                    entries,
                    map.nulls().cloned(),
                    *sorted,
                )
                .map_err(encode)?,
            ))
        }
        (DataType::Dictionary(..), _) => {
            let values = cast(array, target).map_err(encode)?;
            Ok(values)
        }
        _ => cast(array, target).map_err(encode),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Date32Array, Float32Array, Int8Array, Int32Array, Int64Array, StringArray,
        Time32MillisecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    };
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{LogicalType, TimeUnit as ParquetTimeUnit, Type as BasicType};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::schema::types::Type;

    fn write(batch: &RecordBatch) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().expect("temp file");
        let mut writer = ArrowWriter::try_new(file.reopen().expect("open"), batch.schema(), None)
            .expect("writer");
        writer.write(batch).expect("write");
        writer.close().expect("close");
        file
    }

    fn footer(file: &tempfile::NamedTempFile) -> Type {
        let reader = SerializedFileReader::new(file.reopen().expect("open")).expect("reader");
        reader
            .metadata()
            .file_metadata()
            .schema_descr()
            .root_schema()
            .clone()
    }

    fn child<'a>(parent: &'a Type, name: &str) -> &'a Type {
        parent
            .get_fields()
            .iter()
            .find(|field| field.name() == name)
            .unwrap_or_else(|| panic!("no field {name}"))
    }

    fn field_json<'a>(logical: &'a Value, name: &str) -> &'a Value {
        logical["fields"]
            .as_array()
            .expect("fields")
            .iter()
            .find(|f| f["name"] == name)
            .expect("field")
    }

    fn vector_field() -> Field {
        Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Float32, false)), 4),
            true,
        )
    }

    fn wide_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("small", DataType::Int8, true),
            Field::new("day", DataType::Date32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new(
                "at_utc",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("clock", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("price", DataType::Decimal128(15, 2), true),
            vector_field(),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new_list_field(DataType::Int8, true))),
                true,
            ),
            Field::new(
                "point",
                DataType::Struct(
                    vec![
                        Field::new("x", DataType::Float32, false),
                        Field::new("y", DataType::Float32, true),
                    ]
                    .into(),
                ),
                true,
            ),
        ])
    }

    fn wide_batch(schema: &Schema) -> RecordBatch {
        let embedding = arrow::array::FixedSizeListArray::from_iter_primitive::<
            arrow::datatypes::Float32Type,
            _,
            _,
        >(
            vec![Some(vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)]), None],
            4,
        );
        let tags = ListArray::from_iter_primitive::<arrow::datatypes::Int8Type, _, _>(vec![
            Some(vec![Some(1), None]),
            Some(vec![Some(3)]),
        ]);
        let point = StructArray::from(vec![
            (
                Arc::new(Field::new("x", DataType::Float32, false)),
                Arc::new(Float32Array::from(vec![1.0, 2.0])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("y", DataType::Float32, true)),
                Arc::new(Float32Array::from(vec![Some(3.0), None])) as ArrayRef,
            ),
        ]);
        let embedding = cast(
            &embedding,
            schema.field_with_name("embedding").unwrap().data_type(),
        )
        .expect("embedding");
        let tags = cast(&tags, schema.field_with_name("tags").unwrap().data_type()).expect("tags");
        RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int8Array::from(vec![Some(1), None])),
                Arc::new(Date32Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(TimestampMicrosecondArray::from(vec![1_000_000, 2_000_000])),
                Arc::new(TimestampMillisecondArray::from(vec![1_500, 2_500]).with_timezone("UTC")),
                Arc::new(Time32MillisecondArray::from(vec![1_000, 2_000])),
                Arc::new(
                    arrow::array::Decimal128Array::from(vec![12345, 67890])
                        .with_precision_and_scale(15, 2)
                        .unwrap(),
                ),
                embedding,
                tags,
                Arc::new(point),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn iceberg_assigns_stable_ids_and_keeps_every_column() {
        let schema = wide_schema();
        let keys = [PartitionKey::identity("day")];
        let plan = plan(&schema, &keys, true).expect("plan");
        let again = super::plan(&schema, &keys, true).expect("plan");
        assert_eq!(plan.logical, again.logical);
        assert_eq!(plan.schema.fields().len(), schema.fields().len());
        assert_eq!(plan.logical["schema-id"], 0);
        let ids: Vec<i64> = plan.logical["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, (1..=11).collect::<Vec<_>>());
        let embedding = field_json(&plan.logical, "embedding");
        assert_eq!(embedding["type"]["type"], "list");
        assert_eq!(embedding["type"]["element-id"], 12);
        assert_eq!(embedding["type"]["element"], "float");
        assert_eq!(embedding["type"]["element-required"], true);
        assert_eq!(field_json(&plan.logical, "tags")["type"]["element-id"], 13);
        let point = field_json(&plan.logical, "point");
        assert_eq!(point["type"]["fields"][0]["id"], 14);
        assert_eq!(point["type"]["fields"][1]["id"], 15);
        assert_eq!(field_json(&plan.logical, "clock")["type"], "time");
        assert_eq!(field_json(&plan.logical, "at")["type"], "timestamp");
        assert_eq!(field_json(&plan.logical, "at_utc")["type"], "timestamptz");
        assert_eq!(field_json(&plan.logical, "price")["type"], "decimal(15, 2)");
        assert_eq!(field_json(&plan.logical, "small")["type"], "int");
    }

    #[test]
    fn iceberg_parquet_footer_carries_ids_and_annotations() {
        let schema = wide_schema();
        let plan = plan(&schema, &[], true).expect("plan");
        let batch = plan.project(&wide_batch(&schema)).expect("project");
        assert_eq!(batch.schema(), plan.schema);
        let file = write(&batch);
        let root = footer(&file);
        for (index, field) in plan.logical["fields"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
        {
            let column = &root.get_fields()[index];
            assert_eq!(column.name(), field["name"].as_str().unwrap());
            assert_eq!(
                i64::from(column.get_basic_info().id()),
                field["id"].as_i64().unwrap()
            );
        }
        let embedding = child(&root, "embedding");
        let list = &embedding.get_fields()[0];
        let element = &list.get_fields()[0];
        assert_eq!(element.get_basic_info().id(), 12);
        assert_eq!(
            embedding.get_basic_info().logical_type_ref(),
            Some(&LogicalType::List)
        );
        assert_eq!(element.name(), "element");
        let tags = child(&root, "tags");
        assert_eq!(
            tags.get_fields()[0].get_fields()[0].get_basic_info().id(),
            13
        );
        let point = child(&root, "point");
        assert_eq!(child(point, "x").get_basic_info().id(), 14);
        assert_eq!(child(point, "y").get_basic_info().id(), 15);
        let logical = |name: &str| {
            child(&root, name)
                .get_basic_info()
                .logical_type_ref()
                .cloned()
        };
        assert_eq!(
            logical("clock"),
            Some(LogicalType::time(false, ParquetTimeUnit::MICROS))
        );
        assert_eq!(
            logical("at"),
            Some(LogicalType::timestamp(false, ParquetTimeUnit::MICROS))
        );
        assert_eq!(
            logical("at_utc"),
            Some(LogicalType::timestamp(true, ParquetTimeUnit::MICROS))
        );
        assert_eq!(child(&root, "small").get_physical_type(), BasicType::INT32);
    }

    #[test]
    fn delta_omits_identity_partition_columns_from_parquet_only() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new(
                "at_utc",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("small", DataType::Int8, true),
        ]);
        let plan = plan(&schema, &[PartitionKey::identity("region")], false).expect("plan");
        assert_eq!(
            plan.schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "at", "at_utc", "small"]
        );
        let names: Vec<&str> = plan.logical["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["id", "region", "at", "at_utc", "small"]);
        assert_eq!(field_json(&plan.logical, "at")["type"], "timestamp_ntz");
        assert_eq!(field_json(&plan.logical, "at_utc")["type"], "timestamp");
        assert_eq!(field_json(&plan.logical, "small")["type"], "byte");
        assert!(plan.logical.get("schema-id").is_none());

        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(TimestampMicrosecondArray::from(vec![1, 2])),
                Arc::new(TimestampMicrosecondArray::from(vec![3, 4]).with_timezone("UTC")),
                Arc::new(Int8Array::from(vec![5, 6])),
            ],
        )
        .expect("batch");
        let projected = plan.project(&batch).expect("project");
        assert_eq!(projected.num_columns(), 4);
        assert_eq!(
            projected.column(0).to_data().buffers()[0].as_ptr(),
            batch.column(0).to_data().buffers()[0].as_ptr()
        );
        let file = write(&projected);
        let root = footer(&file);
        let names: Vec<&str> = root.get_fields().iter().map(|f| f.name()).collect();
        assert_eq!(names, ["id", "at", "at_utc", "small"]);
        assert!(
            root.get_fields()
                .iter()
                .all(|f| !f.get_basic_info().has_id())
        );
    }

    #[test]
    fn delta_rejects_what_it_cannot_store() {
        let base = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("day", DataType::Date32, true),
        ]);
        let bucket = PartitionKey {
            column: "id".into(),
            transform: PartitionTransform::Bucket(4),
        };
        assert!(plan(&base, std::slice::from_ref(&bucket), false).is_err());
        assert!(plan(&base, &[bucket], true).is_ok());
        assert!(plan(&Schema::empty(), &[], false).is_err());
        assert!(plan(&Schema::empty(), &[], true).is_err());
        assert!(plan(&base, &[PartitionKey::identity("nope")], false).is_err());
        assert!(
            plan(
                &base,
                &[PartitionKey::identity("id"), PartitionKey::identity("day")],
                false
            )
            .is_err()
        );
        let time = Schema::new(vec![Field::new(
            "clock",
            DataType::Time64(TimeUnit::Microsecond),
            true,
        )]);
        assert!(plan(&time, &[], false).is_err());
        assert!(plan(&time, &[], true).is_ok());
        let nanos = Schema::new(vec![Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]);
        assert!(plan(&nanos, &[], true).is_err());
        assert!(plan(&nanos, &[], false).is_err());
        let list_key = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            vector_field(),
        ]);
        assert!(plan(&list_key, &[PartitionKey::identity("embedding")], false).is_err());
    }

    #[test]
    fn delta_vectors_keep_dimension_and_precision() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            vector_field(),
        ]);
        let plan = plan(&schema, &[], false).expect("plan");
        assert_eq!(
            plan.schema.field(1).data_type(),
            schema.field(1).data_type()
        );
        let embedding = field_json(&plan.logical, "embedding");
        assert_eq!(embedding["type"]["type"], "array");
        assert_eq!(embedding["type"]["elementType"], "float");
        assert_eq!(embedding["type"]["containsNull"], false);
    }

    #[test]
    fn unchanged_columns_are_not_copied() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .expect("batch");
        let projected = plan(&schema, &[], false).unwrap().project(&batch).unwrap();
        for index in 0..2 {
            assert_eq!(
                projected.column(index).to_data().buffers()[0].as_ptr(),
                batch.column(index).to_data().buffers()[0].as_ptr()
            );
        }
        let mismatched = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        assert!(
            plan(&schema, &[], false)
                .unwrap()
                .project(&mismatched)
                .is_err()
        );
    }

    #[test]
    fn iceberg_map_gets_key_and_value_ids() {
        let entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("k", DataType::Utf8, false),
                    Field::new("v", DataType::Int32, true),
                ]
                .into(),
            ),
            false,
        );
        let schema = Schema::new(vec![Field::new(
            "attrs",
            DataType::Map(Arc::new(entries), false),
            true,
        )]);
        let plan = plan(&schema, &[], true).expect("plan");
        let attrs = field_json(&plan.logical, "attrs");
        assert_eq!(attrs["type"]["key-id"], 2);
        assert_eq!(attrs["type"]["value-id"], 3);
        let mut builder = arrow::array::MapBuilder::new(
            None,
            arrow::array::StringBuilder::new(),
            arrow::array::Int32Builder::new(),
        );
        builder.keys().append_value("a");
        builder.values().append_value(1);
        builder.append(true).unwrap();
        let map = builder.finish();
        let map = cast(&map, schema.field(0).data_type()).expect("cast map");
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![map]).expect("batch");
        let projected = plan.project(&batch).expect("project");
        let file = write(&projected);
        let root = footer(&file);
        let attrs = child(&root, "attrs");
        let pairs = &attrs.get_fields()[0];
        assert_eq!(child(pairs, "key").get_basic_info().id(), 2);
        assert_eq!(child(pairs, "value").get_basic_info().id(), 3);
    }

    #[test]
    fn real_generated_schemas_plan_for_both_table_formats() {
        let options = crate::GeneratorOptions::default();
        for benchmark in crate::Benchmark::all() {
            for table in benchmark.tables() {
                let Ok(schema) = crate::table_schema(benchmark, table, &options) else {
                    continue;
                };
                let iceberg = plan(&schema, &[], true)
                    .unwrap_or_else(|e| panic!("{} {table} iceberg: {e}", benchmark.name()));
                assert_eq!(iceberg.schema.fields().len(), schema.fields().len());
                let ids: Vec<i64> = iceberg.logical["fields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|f| f["id"].as_i64().unwrap())
                    .collect();
                assert_eq!(ids[0], 1);
                let delta = plan(&schema, &[], false);
                let has_time = schema
                    .fields()
                    .iter()
                    .any(|f| matches!(f.data_type(), DataType::Time32(_) | DataType::Time64(_)));
                assert_eq!(delta.is_err(), has_time, "{} {table}", benchmark.name());
            }
        }
    }
}
