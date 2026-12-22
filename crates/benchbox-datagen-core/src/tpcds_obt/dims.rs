//! The dimension tables of a run: generated once in memory with the library's own TPC-DS generators and looked
//! up by dense surrogate key (the SCD2 tables by the key of the version in effect, which the sales row stores).

use std::sync::atomic::AtomicBool;

use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::compute::{CastOptions, cast_with_options, concat};
use arrow::datatypes::UInt32Type;
use arrow::error::ArrowError;

use super::plan::{Kind, Plan};
use crate::generate::{self, Slice};
use crate::{Benchmark, Error, GeneratorOptions, pipeline, tpcds};

pub(crate) struct Dimension {
    pub columns: Vec<ArrayRef>,
    pub rows: usize,
    pub first_sk: i64,
}

impl Dimension {
    /// The row each surrogate key names; NULL for a NULL key and for a key that is no row of the table.
    pub(crate) fn rows_of(&self, keys: &Int32Array) -> arrow::array::UInt32Array {
        let (first, rows) = (self.first_sk, self.rows as i64);
        keys.unary_opt::<_, UInt32Type>(|key| {
            let row = i64::from(key) - first;
            (0..rows).contains(&row).then_some(row as u32)
        })
    }
}

pub(crate) struct Dimensions {
    tables: Vec<Option<Dimension>>,
}

impl Dimensions {
    pub(crate) fn table(&self, table: usize) -> &Dimension {
        self.tables[table]
            .as_ref()
            .expect("the plan reads only the dimension tables it built")
    }

    /// Generates every dimension table the plan reads. Tables are cut into parts that run in parallel and join
    /// in part order, so the result does not depend on `workers`.
    pub(crate) fn build(
        plan: &Plan,
        scale_factor: f64,
        workers: usize,
        cancel: &AtomicBool,
    ) -> Result<Dimensions, Error> {
        let wanted = plan.dimension_tables();
        let mut jobs: Vec<(usize, Slice)> = Vec::new();
        let mut remaining = vec![0usize; plan.tables.len()];
        for &table in &wanted {
            for slice in generate::plan(
                Benchmark::Tpcds,
                &plan.tables[table].name,
                scale_factor,
                None,
                0,
                &GeneratorOptions::Default,
            )
            .iter()
            {
                jobs.push((table, slice));
                remaining[table] += 1;
            }
        }
        let mut parts: Vec<Vec<Vec<Vec<ArrayRef>>>> = vec![Vec::new(); plan.tables.len()];
        let mut tables: Vec<Option<Dimension>> = (0..plan.tables.len()).map(|_| None).collect();
        pipeline::ordered(
            jobs.len() as u64,
            workers,
            workers * 2,
            cancel,
            Error::worker_failure,
            |job| {
                let (table, Slice::Tpcds(range)) = &jobs[job as usize] else {
                    unreachable!("TPC-DS plans contain only TPC-DS slices")
                };
                let spec = &plan.tables[*table];
                let reader = tpcds::batches(&spec.name, scale_factor, range.clone());
                let mut columns: Vec<Vec<ArrayRef>> = vec![Vec::new(); spec.columns.len()];
                for batch in reader {
                    let batch = batch.map_err(encode_error)?;
                    if batch.num_columns() != spec.columns.len() {
                        return Err(Error::Encode(format!(
                            "{} has {} columns, the OBT specification lists {}",
                            spec.name,
                            batch.num_columns(),
                            spec.columns.len()
                        )));
                    }
                    for (column, ((_, kind), array)) in
                        spec.columns.iter().zip(batch.columns()).enumerate()
                    {
                        columns[column].push(to_kind(array, *kind)?);
                    }
                }
                Ok((*table, columns))
            },
            |(table, columns)| {
                parts[table].push(columns);
                remaining[table] -= 1;
                if remaining[table] == 0 {
                    let spec = &plan.tables[table];
                    let parts = std::mem::take(&mut parts[table]);
                    let columns = (0..spec.columns.len())
                        .map(|column| {
                            let pieces: Vec<&dyn Array> = parts
                                .iter()
                                .flat_map(|part| part[column].iter().map(|array| array.as_ref()))
                                .collect();
                            concat(&pieces).map_err(encode_error)
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    tables[table] = Some(Dimension {
                        rows: columns[0].len(),
                        columns,
                        first_sk: spec.first_sk,
                    });
                }
                Ok(())
            },
        )?;
        Ok(Dimensions { tables })
    }
}

pub(crate) fn encode_error(error: ArrowError) -> Error {
    Error::Encode(error.to_string())
}

/// Converts a generated column to the OBT type of `kind`. An integer outside 32 bits is an error.
pub(crate) fn to_kind(array: &ArrayRef, kind: Kind) -> Result<ArrayRef, Error> {
    let target = kind.data_type();
    if array.data_type() == &target {
        return Ok(array.clone());
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(array, &target, &options).map_err(encode_error)
}
