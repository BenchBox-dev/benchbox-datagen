//! The column plan of the TPC-DS OBT, read from `spec.json`: which dimension tables the mode needs, the
//! roles that look their rows up, and for every output column and channel the source of its value.

use std::sync::{Arc, LazyLock};

use arrow::array::Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde_json::Value;

use super::dims::Dimensions;

pub(crate) const SPEC: &str = include_str!("spec.json");

pub(crate) const CHANNELS: [&str; 3] = ["store", "web", "catalog"];
pub(crate) const INCOME_BAND_BOUNDS: [&str; 2] = ["ib_lower_bound", "ib_upper_bound"];
const INCOME_BAND_TABLE: &str = "income_band";
pub(crate) const INCOME_BAND_KEY_COLUMN: &str = "hd_income_band_sk";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Int,
    Decimal,
    Text,
    Date,
}

impl Kind {
    fn parse(sql_type: &str) -> Kind {
        match sql_type {
            "INTEGER" => Kind::Int,
            "DECIMAL(15,2)" => Kind::Decimal,
            "DATE" => Kind::Date,
            text if text.starts_with("CHAR(") || text.starts_with("VARCHAR(") => Kind::Text,
            other => unreachable!("spec.json has no column type {other:?}"),
        }
    }

    pub(crate) fn data_type(self) -> DataType {
        match self {
            Kind::Int => DataType::Int32,
            Kind::Decimal => DataType::Decimal128(15, 2),
            Kind::Text => DataType::Utf8,
            Kind::Date => DataType::Date32,
        }
    }
}

/// A table of the spec: the columns of a sales, returns or dimension table in `dat_index` order.
pub(crate) struct SpecTable {
    pub name: String,
    pub columns: Vec<(String, Kind)>,
    /// The surrogate key of the first row of a dimension table.
    pub first_sk: i64,
}

impl SpecTable {
    pub(crate) fn column(&self, name: &str) -> usize {
        self.columns
            .iter()
            .position(|(column, _)| column == name)
            .unwrap_or_else(|| panic!("{} has a column {name}", self.name))
    }
}

pub(crate) struct ChannelPlan {
    pub sales: usize,
    pub returns: usize,
    /// (sales column, returns column) of the ticket or order number and of the item, which pair a return with its sale.
    pub pair: [(usize, usize); 2],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Absent,
    Sales(usize),
    Returns(usize),
    /// A column of the dimension row another role found.
    Via {
        role: usize,
        column: usize,
    },
}

pub(crate) struct Role {
    pub table: usize,
    pub income_band: bool,
    pub keys: [Key; 3],
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    Null,
    Literal(String),
    HasReturn,
    Sales(usize),
    Returns(usize),
    /// Column `column` of the table of `role`, from the row the role found.
    Dim {
        role: usize,
        column: usize,
    },
    /// Column `column` of the income band the household demographics row of `role` points at.
    Band {
        role: usize,
        column: usize,
    },
}

pub(crate) struct Column {
    pub name: String,
    pub kind: Kind,
    pub nullable: bool,
    pub cells: [Cell; 3],
}

pub(crate) struct Plan {
    pub tables: Vec<SpecTable>,
    pub channels: [ChannelPlan; 3],
    pub roles: Vec<Role>,
    /// Per channel and role, the first role that finds the same dimension row for every sale line: roles
    /// that share a table and a key (store's `bill_cdemo` and `ship_cdemo`, both `ss_cdemo_sk`) share one lookup.
    pub canonical: [Vec<usize>; 3],
    pub columns: Vec<Column>,
    pub income_band: usize,
    pub coverage: Coverage,
}

pub(crate) struct Coverage {
    pub from: String,
    pub to: String,
    pub date_dim: usize,
    pub item: usize,
    pub date_column: usize,
    pub sold_date_fact: usize,
    pub item_fact: usize,
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("spec.json {key} is a string"))
}

fn items<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value[key]
        .as_array()
        .unwrap_or_else(|| panic!("spec.json {key} is an array"))
}

fn dat_index(source: &Value) -> usize {
    source["dat_index"]
        .as_u64()
        .expect("spec.json dat_index is a number") as usize
}

fn channel_index(name: &str) -> usize {
    CHANNELS
        .iter()
        .position(|channel| *channel == name)
        .unwrap_or_else(|| panic!("channel {name} is known"))
}

static SPEC_JSON: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(SPEC).expect("spec.json is valid JSON"));

impl Plan {
    /// The plan of `mode` (`full` or `minimal`).
    pub(crate) fn new(mode: &str) -> Plan {
        let spec: &Value = &SPEC_JSON;
        let table_specs = spec["tables"].as_object().expect("spec.json tables");
        let tables: Vec<SpecTable> = table_specs
            .iter()
            .map(|(name, table)| SpecTable {
                name: name.clone(),
                columns: items(table, "columns")
                    .iter()
                    .map(|column| {
                        (
                            column[0].as_str().expect("column name").to_owned(),
                            Kind::parse(column[1].as_str().expect("column type")),
                        )
                    })
                    .collect(),
                first_sk: table["first_sk"].as_i64().unwrap_or(0),
            })
            .collect();
        let table_index = |name: &str| -> usize {
            tables
                .iter()
                .position(|table| table.name == name)
                .unwrap_or_else(|| panic!("spec.json has table {name}"))
        };

        let channel_specs = &spec["channels"];
        let channels = CHANNELS.map(|name| {
            let channel = &channel_specs[name];
            let sales = table_index(text(channel, "sales"));
            let returns = table_index(text(channel, "returns"));
            let pair = items(channel, "pair_on");
            let pair_column = |position: usize| {
                let names = pair[position].as_array().expect("pair_on entry");
                (
                    tables[sales].column(names[0].as_str().expect("sales column")),
                    tables[returns].column(names[1].as_str().expect("returns column")),
                )
            };
            ChannelPlan {
                sales,
                returns,
                pair: [pair_column(0), pair_column(1)],
            }
        });

        let in_mode = |role: &&Value| items(role, "modes").iter().any(|m| m == mode);
        let role_specs: Vec<&Value> = items(spec, "roles").iter().filter(in_mode).collect();
        assert!(!role_specs.is_empty(), "unknown dimension mode {mode:?}");
        let role_position = |name: &str| -> usize {
            role_specs
                .iter()
                .position(|role| text(role, "name") == name)
                .unwrap_or_else(|| panic!("role {name} is in mode {mode}"))
        };
        let mut roles: Vec<Role> = Vec::with_capacity(role_specs.len());
        for role in &role_specs {
            let table = table_index(text(role, "table"));
            let keys = if let Some(via) = role.get("via") {
                let parent = role_position(text(via, "role"));
                let column = tables[roles[parent].table].column(text(via, "column"));
                // A role reached through an absent role is absent too, as the reference skips its join.
                CHANNELS.map(|channel| {
                    let channel = channel_index(channel);
                    if roles[parent].keys[channel] == Key::Absent {
                        Key::Absent
                    } else {
                        Key::Via {
                            role: parent,
                            column,
                        }
                    }
                })
            } else {
                CHANNELS.map(|channel| match &role["keys"][channel] {
                    Value::Null => Key::Absent,
                    key => {
                        let column = dat_index(key);
                        if text(key, "side") == "sales" {
                            Key::Sales(column)
                        } else {
                            Key::Returns(column)
                        }
                    }
                })
            };
            roles.push(Role {
                table,
                income_band: role["income_band"].as_bool().expect("income_band"),
                keys,
            });
        }

        let mut columns: Vec<Column> = Vec::new();
        for fact in items(spec, "facts") {
            let cells = CHANNELS.map(|channel| {
                let source = &fact["sources"][channel];
                if source.is_null() {
                    Cell::Null
                } else if let Some(literal) = source.get("literal") {
                    Cell::Literal(literal.as_str().expect("literal").to_owned())
                } else if source.get("derived").is_some() {
                    Cell::HasReturn
                } else if text(source, "side") == "sales" {
                    Cell::Sales(dat_index(source))
                } else {
                    Cell::Returns(dat_index(source))
                }
            });
            columns.push(Column {
                name: text(fact, "name").to_owned(),
                kind: Kind::parse(text(fact, "type")),
                nullable: fact["nullable"].as_bool().expect("nullable"),
                cells,
            });
        }
        let income_band = table_index(INCOME_BAND_TABLE);
        for (position, role) in roles.iter().enumerate() {
            let prefix = text(role_specs[position], "prefix");
            for (column, (name, kind)) in tables[role.table].columns.iter().enumerate() {
                let name = format!("{prefix}{}", name.to_lowercase());
                columns.push(Column {
                    nullable: true,
                    name,
                    kind: *kind,
                    cells: CHANNELS.map(|channel| {
                        if role.keys[channel_index(channel)] == Key::Absent {
                            Cell::Null
                        } else {
                            Cell::Dim {
                                role: position,
                                column,
                            }
                        }
                    }),
                });
            }
        }
        for (position, role) in roles.iter().enumerate() {
            if !role.income_band {
                continue;
            }
            let prefix = text(role_specs[position], "prefix");
            for bound in INCOME_BAND_BOUNDS {
                let column = tables[income_band].column(bound);
                columns.push(Column {
                    name: format!("{prefix}{bound}"),
                    kind: tables[income_band].columns[column].1,
                    nullable: true,
                    cells: CHANNELS.map(|channel| {
                        if role.keys[channel_index(channel)] == Key::Absent {
                            Cell::Null
                        } else {
                            Cell::Band {
                                role: position,
                                column,
                            }
                        }
                    }),
                });
            }
        }

        let date_dim = table_index("date_dim");
        let item = table_index("item");
        let fact = |name: &str| {
            columns
                .iter()
                .position(|column| column.name == name)
                .unwrap_or_else(|| panic!("the OBT has a fact {name}"))
        };
        let range = spec["coverage"]["sold_date_range"]
            .as_array()
            .expect("coverage range");
        let coverage = Coverage {
            from: range[0].as_str().expect("from").to_owned(),
            to: range[1].as_str().expect("to").to_owned(),
            date_dim,
            item,
            date_column: tables[date_dim].column("d_date"),
            sold_date_fact: fact("sold_date_sk"),
            item_fact: fact("item_sk"),
        };
        let canonical = std::array::from_fn(|channel| {
            let mut canonical: Vec<usize> = Vec::with_capacity(roles.len());
            for (position, role) in roles.iter().enumerate() {
                let same = |other: usize| {
                    let other_role = &roles[other];
                    canonical[other] == other
                        && other_role.table == role.table
                        && match (other_role.keys[channel], role.keys[channel]) {
                            (
                                Key::Via {
                                    role: left,
                                    column: left_column,
                                },
                                Key::Via {
                                    role: right,
                                    column: right_column,
                                },
                            ) => canonical[left] == canonical[right] && left_column == right_column,
                            (left, right) => left == right,
                        }
                };
                let first = (0..position).find(|other| same(*other)).unwrap_or(position);
                canonical.push(first);
            }
            canonical
        });
        Plan {
            tables,
            channels,
            roles,
            canonical,
            columns,
            income_band,
            coverage,
        }
    }

    /// The Arrow schema of the output. Four fact columns are `NOT NULL`. The reference build's Parquet file also
    /// marks a column of the item role required when the item table has no NULL in it (DuckDB proves the join to
    /// `item` always matches and keeps the column's statistics), so `item_i_item_sk` and `item_i_item_id` always
    /// are, and a column such as `item_i_brand` is whenever the table happens to hold no NULL there.
    pub(crate) fn schema(&self, dims: &Dimensions) -> SchemaRef {
        let item = dims.table(self.coverage.item);
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|column| {
                let required = !column.nullable
                    || match &column.cells[0] {
                        Cell::Dim { role, column } => {
                            self.roles[*role].table == self.coverage.item
                                && item.columns[*column].null_count() == 0
                        }
                        _ => false,
                    };
                Field::new(&column.name, column.kind.data_type(), !required)
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// The dimension tables the mode reads, in table order.
    pub(crate) fn dimension_tables(&self) -> Vec<usize> {
        let mut needed = vec![false; self.tables.len()];
        for role in &self.roles {
            needed[role.table] = true;
            if role.income_band {
                needed[self.income_band] = true;
            }
        }
        needed[self.coverage.date_dim] = true;
        needed[self.coverage.item] = true;
        (0..needed.len()).filter(|table| needed[*table]).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_have_the_published_column_counts_and_types() {
        let count = |plan: &Plan, kind: Kind| {
            plan.columns
                .iter()
                .filter(|column| column.kind == kind)
                .count()
        };
        let full = Plan::new("full");
        assert_eq!(full.columns.len(), 715);
        assert_eq!(
            [Kind::Int, Kind::Text, Kind::Decimal, Kind::Date].map(|kind| count(&full, kind)),
            [304, 345, 45, 21]
        );
        let minimal = Plan::new("minimal");
        assert_eq!(minimal.columns.len(), 424);
        assert_eq!(
            [Kind::Int, Kind::Text, Kind::Decimal, Kind::Date].map(|kind| count(&minimal, kind)),
            [176, 198, 37, 13]
        );
    }

    #[test]
    fn four_fact_columns_are_declared_required() {
        let plan = Plan::new("full");
        let required: Vec<&str> = plan
            .columns
            .iter()
            .filter(|column| !column.nullable)
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(required, ["channel", "sale_id", "item_sk", "has_return"]);
    }

    #[test]
    fn roles_reached_through_a_customer_follow_the_customer_key() {
        let plan = Plan::new("full");
        let via: Vec<Key> = plan
            .roles
            .iter()
            .filter(|role| matches!(role.keys[0], Key::Via { .. }))
            .map(|role| role.keys[0])
            .collect();
        assert_eq!(via.len(), 8);
    }
}
