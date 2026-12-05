//! The TPC-DS OBT specification (`src/tpcds_obt/spec.json`) must describe exactly the columns of the BenchBox
//! `tpcds_sales_returns_obt` table at the commit recorded in `src/tpcds_obt/schema_snapshot.txt`, in both dimension
//! modes, and every source it names must exist in the library's TPC-DS schema.

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

const SPEC: &str = include_str!("../src/tpcds_obt/spec.json");
const SNAPSHOT: &str = include_str!("../src/tpcds_obt/schema_snapshot.txt");
const LIBRARY_SCHEMA: &str = include_str!("../src/tpcds_schema.txt");

const CHANNELS: [&str; 3] = ["store", "web", "catalog"];
const INCOME_BAND_COLUMNS: [&str; 2] = ["ib_lower_bound", "ib_upper_bound"];

#[derive(Debug, PartialEq, Eq)]
struct Column {
    name: String,
    sql_type: String,
    nullable: bool,
}

fn spec() -> Value {
    serde_json::from_str(SPEC).expect("spec.json is valid JSON")
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("{key} is a string in {value}"))
}

fn items<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value[key]
        .as_array()
        .unwrap_or_else(|| panic!("{key} is an array"))
}

fn in_mode(role: &Value, mode: &str) -> bool {
    items(role, "modes").iter().any(|m| m == mode)
}

/// The OBT columns of `mode` as the spec defines them: the facts, the columns of every role of the mode
/// (prefix plus the lower-cased table column), then the income-band bounds of the roles that carry them.
fn spec_columns(spec: &Value, mode: &str) -> Vec<Column> {
    let tables = &spec["tables"];
    let table_type = |table: &str, column: &str| -> String {
        items(&tables[table], "columns")
            .iter()
            .find(|c| c[0] == column)
            .and_then(|c| c[1].as_str())
            .unwrap_or_else(|| panic!("{table}.{column} has a type"))
            .to_owned()
    };
    let roles: Vec<&Value> = items(spec, "roles")
        .iter()
        .filter(|role| in_mode(role, mode))
        .collect();
    let mut columns: Vec<Column> = items(spec, "facts")
        .iter()
        .map(|fact| Column {
            name: text(fact, "name").to_owned(),
            sql_type: text(fact, "type").to_owned(),
            nullable: fact["nullable"].as_bool().expect("nullable is a bool"),
        })
        .collect();
    for role in &roles {
        let table = text(role, "table");
        for column in items(&tables[table], "columns") {
            let source = column[0].as_str().expect("column name");
            columns.push(Column {
                name: format!("{}{}", text(role, "prefix"), source.to_lowercase()),
                sql_type: table_type(table, source),
                nullable: true,
            });
        }
    }
    for role in roles.iter().filter(|role| {
        role["income_band"]
            .as_bool()
            .expect("income_band is a bool")
    }) {
        for bound in INCOME_BAND_COLUMNS {
            columns.push(Column {
                name: format!("{}{bound}", text(role, "prefix")),
                sql_type: table_type("income_band", bound),
                nullable: true,
            });
        }
    }
    columns
}

fn snapshot_columns(mode: &str) -> Vec<Column> {
    let mut expected_ordinal = 1;
    SNAPSHOT
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(fields.len(), 5, "snapshot line {line:?}");
            (fields[0] == mode).then(|| {
                let ordinal: usize = fields[1].parse().expect("ordinal");
                assert_eq!(ordinal, expected_ordinal, "{mode} ordinals are consecutive");
                expected_ordinal += 1;
                Column {
                    name: fields[2].to_owned(),
                    sql_type: fields[3].to_owned(),
                    nullable: match fields[4] {
                        "null" => true,
                        "not_null" => false,
                        other => panic!("nullability {other:?}"),
                    },
                }
            })
        })
        .collect()
}

#[test]
fn the_spec_lists_exactly_the_snapshot_columns_in_both_modes() {
    let spec = spec();
    for (mode, count) in [("full", 715), ("minimal", 424)] {
        let expected = snapshot_columns(mode);
        assert_eq!(expected.len(), count, "{mode} snapshot column count");
        let actual = spec_columns(&spec, mode);
        assert_eq!(actual.len(), expected.len(), "{mode} column count");
        for (position, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "{mode} column {}", position + 1);
        }
    }
}

#[test]
fn the_spec_and_the_snapshot_name_the_same_benchbox_sources() {
    let spec = spec();
    let reference = &spec["reference"];
    let commit = SNAPSHOT
        .lines()
        .find_map(|line| line.strip_prefix("# benchbox_commit "))
        .expect("snapshot records the commit");
    assert_eq!(commit.trim(), text(reference, "benchbox_commit"));
    let blobs = reference["blobs"].as_object().expect("blobs");
    let recorded: BTreeMap<&str, &str> = SNAPSHOT
        .lines()
        .filter_map(|line| line.strip_prefix("# blob "))
        .filter_map(|rest| rest.split_once(' '))
        .collect();
    assert!(!blobs.is_empty());
    for (path, sha) in blobs {
        assert_eq!(
            recorded.get(path.as_str()).copied(),
            sha.as_str(),
            "blob of {path}"
        );
    }
}

fn library_tables() -> HashMap<String, Vec<(String, String)>> {
    let mut tables: HashMap<String, Vec<(String, String)>> = HashMap::new();
    for line in LIBRARY_SCHEMA.lines() {
        let mut parts = line.split_whitespace();
        if let (Some(table), Some(column), Some(arrow)) = (parts.next(), parts.next(), parts.next())
        {
            tables
                .entry(table.to_owned())
                .or_default()
                .push((column.to_owned(), arrow.to_owned()));
        }
    }
    tables
}

/// The library's Arrow type that carries an OBT SQL type before the writer narrows it.
fn arrow_family(sql_type: &str) -> &'static str {
    match sql_type.split('(').next().expect("a type name") {
        "INTEGER" => "int64",
        "DECIMAL" => "decimal128(15,2)",
        "DATE" => "date32",
        "CHAR" | "VARCHAR" => "string",
        other => panic!("unexpected OBT type {other}"),
    }
}

#[test]
fn every_table_column_of_the_spec_is_a_library_column_at_the_same_position() {
    let spec = spec();
    let library = library_tables();
    for (table, entry) in spec["tables"].as_object().expect("tables") {
        let expected = library
            .get(table)
            .unwrap_or_else(|| panic!("{table} is a library table"));
        let columns = items(entry, "columns");
        assert_eq!(columns.len(), expected.len(), "{table} column count");
        for (column, (name, arrow)) in columns.iter().zip(expected) {
            assert_eq!(column[0], name.as_str(), "{table} column name");
            let index = usize::try_from(column[2].as_u64().expect("dat_index")).expect("index");
            assert_eq!(&expected[index].0, name, "{table}.{name} dat_index");
            let sql_type = column[1]
                .as_str()
                .unwrap_or_else(|| panic!("{table}.{name} has a type"));
            assert_eq!(arrow_family(sql_type), arrow, "{table}.{name} type family");
        }
        if entry["kind"] == "dimension" {
            let pk = text(entry, "pk");
            assert_eq!(columns[0][0], pk, "{table} primary key is the first column");
            assert!(entry["first_sk"].is_i64() || entry["first_sk"].is_u64());
            assert!(matches!(text(entry, "method"), "in_memory" | "on_demand"));
        }
    }
}

#[test]
fn every_fact_and_role_key_names_a_real_channel_column() {
    let spec = spec();
    let library = library_tables();
    let channels = spec["channels"].as_object().expect("channels");
    assert_eq!(channels.len(), CHANNELS.len());
    let table_of = |channel: &str, side: &str| -> &str { text(&channels[channel], side) };
    let check = |channel: &str, source: &Value, what: &str| {
        let side = text(source, "side");
        let table = table_of(channel, if side == "sales" { "sales" } else { "returns" });
        let column = text(source, "column");
        let index = usize::try_from(source["dat_index"].as_u64().expect("dat_index")).unwrap();
        assert_eq!(
            library[table].get(index).map(|c| c.0.as_str()),
            Some(column),
            "{what} {channel}: {table}.{column}"
        );
        if let Some(named) = source.get("table") {
            assert_eq!(named, table, "{what} {channel} table");
        }
    };
    for fact in items(&spec, "facts") {
        let name = text(fact, "name");
        for channel in CHANNELS {
            match &fact["sources"][channel] {
                Value::Null => {}
                source if source.get("side").is_some() => check(channel, source, name),
                source => assert!(
                    source.get("literal").is_some() || source.get("derived").is_some(),
                    "{name} {channel} source {source}"
                ),
            }
        }
    }
    let roles = items(&spec, "roles");
    let names: Vec<&str> = roles.iter().map(|role| text(role, "name")).collect();
    for role in roles {
        let name = text(role, "name");
        assert!(
            spec["tables"][text(role, "table")].is_object(),
            "{name} table"
        );
        assert!(
            role.get("keys").is_some() != role.get("via").is_some(),
            "{name} declares exactly one of keys and via"
        );
        if let Some(keys) = role.get("keys") {
            for channel in CHANNELS {
                if keys[channel].is_object() {
                    check(channel, &keys[channel], name);
                }
            }
        }
        if let Some(via) = role.get("via") {
            let parent = text(via, "role");
            let parent_index = names
                .iter()
                .position(|n| *n == parent)
                .expect("via role exists");
            assert!(parent_index < names.iter().position(|n| *n == name).unwrap());
            assert_eq!(
                text(&roles[parent_index], "table"),
                "customer",
                "{name} via customer"
            );
            let column = text(via, "column");
            assert!(
                library["customer"].iter().any(|c| c.0 == column),
                "{name} via {column}"
            );
            for mode in items(role, "modes") {
                assert!(
                    in_mode(&roles[parent_index], mode.as_str().unwrap()),
                    "{name} parent mode"
                );
            }
        }
    }
}

#[test]
fn returns_pair_on_ticket_or_order_and_item() {
    let spec = spec();
    let library = library_tables();
    for channel in CHANNELS {
        let entry = &spec["channels"][channel];
        let pairs = items(entry, "pair_on");
        assert_eq!(pairs.len(), 2, "{channel} pairs on two columns");
        for pair in pairs {
            for (column, side) in [(&pair[0], "sales"), (&pair[1], "returns")] {
                let table = text(entry, side);
                assert!(
                    library[table]
                        .iter()
                        .any(|c| c.0 == column.as_str().unwrap()),
                    "{channel} {table}.{column}"
                );
            }
        }
    }
}
