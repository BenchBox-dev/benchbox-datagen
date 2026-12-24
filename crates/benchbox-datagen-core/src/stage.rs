use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::UNIX_EPOCH;

use crate::layout::digest;
use arrow::array::ArrayRef;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};
use benchbox_datagen_writers::{DigestWriter, EncoderThreads, ParallelParquetWriter, file_metrics};
use serde_json::{Value, json};

use crate::output::thread_counts;
use crate::physical::PhysicalSchema;
use crate::sort::{Partitions, SortConfig, sort_table_into};
use crate::{
    Compression, Error, Format, OutputRequest, TableRequest, generate, partition, physical,
    validate_layout, validated_table,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TableFormat {
    Delta,
    Iceberg,
}

impl std::str::FromStr for TableFormat {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self, Error> {
        match name {
            "delta" => Ok(Self::Delta),
            "iceberg" => Ok(Self::Iceberg),
            _ => Err(Error::UnknownFormat(name.to_owned())),
        }
    }
}

fn write_error(error: impl std::fmt::Display) -> Error {
    Error::Write(error.to_string())
}

fn encode_error(error: impl std::fmt::Display) -> Error {
    Error::Encode(error.to_string())
}

type Writer = ParallelParquetWriter<DigestWriter<BufWriter<File>>>;

struct ActiveFile {
    name: String,
    ordinal: u64,
    partition: Vec<Value>,
    rows: u64,
    writer: Writer,
}

struct Output<'a> {
    dir: &'a Path,
    physical: PhysicalSchema,
    compression: Compression,
    group_rows: Option<usize>,
    encoders: Arc<EncoderThreads>,
    files: Vec<Value>,
    active: Option<ActiveFile>,
}

impl Output<'_> {
    fn open(&mut self, ordinal: u64, partition: Vec<Value>) -> Result<(), Error> {
        let name = format!("part-{ordinal:08}.parquet");
        let file = File::create_new(self.dir.join(&name)).map_err(write_error)?;
        let writer = ParallelParquetWriter::new(
            DigestWriter::new(BufWriter::new(file)),
            self.physical.schema.clone(),
            self.compression,
            &[],
            None,
            self.group_rows,
            self.encoders.clone(),
        )
        .map_err(encode_error)?;
        self.active = Some(ActiveFile {
            name,
            ordinal,
            partition,
            rows: 0,
            writer,
        });
        Ok(())
    }

    fn append(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        let active = self.active.as_mut().expect("open output");
        active.writer.write(batch).map_err(encode_error)?;
        active.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn close(&mut self) -> Result<(), Error> {
        let Some(active) = self.active.take() else {
            return Ok(());
        };
        let (sink, metadata) = active.writer.finish_with_metadata().map_err(encode_error)?;
        let (mut file, bytes, sha256) = sink.into_parts();
        file.flush().map_err(write_error)?;
        file.get_ref().sync_all().map_err(write_error)?;
        let attrs = file.get_ref().metadata().map_err(write_error)?;
        if attrs.len() != bytes || metadata.file_metadata().num_rows() as u64 != active.rows {
            return Err(Error::Write(
                "inconsistent file size or row count at close".into(),
            ));
        }
        let modified = attrs
            .modified()
            .map_err(write_error)?
            .duration_since(UNIX_EPOCH)
            .map_err(write_error)?;
        let metrics = file_metrics(&metadata, &self.physical.schema).map_err(encode_error)?;
        self.files.push(json!({
            "name": active.name, "ordinal": active.ordinal, "rows": active.rows, "bytes": bytes,
            "modified_ms": modified.as_millis(), "modified_ns": modified.as_nanos(),
            "sha256": sha256, "partition": active.partition, "metrics": metrics,
        }));
        Ok(())
    }

    fn run(
        &mut self,
        batch: &RecordBatch,
        mut start: usize,
        end: usize,
        limit: u64,
        values: &[ArrayRef],
        iceberg: bool,
    ) -> Result<(), Error> {
        while start < end {
            if self.active.is_none() {
                let tuple = values
                    .iter()
                    .map(|col| partition::value(col, start, iceberg))
                    .collect::<Result<Vec<_>, _>>()?;
                self.open(self.files.len() as u64 + 1, tuple)?;
            }
            let remaining = limit - self.active.as_ref().expect("open output").rows;
            let count = remaining.min((end - start) as u64) as usize;
            if start == 0 && count == batch.num_rows() {
                self.append(batch)?;
            } else {
                self.append(&batch.slice(start, count))?;
            }
            if remaining == count as u64 {
                self.close()?;
            }
            start += count;
        }
        Ok(())
    }
}

fn ordered_output(
    config: &SortConfig<'_>,
    layout: &crate::NormalizedTableLayout,
    converter: Option<RowConverter>,
    parts: i32,
    output: &mut Output<'_>,
) -> Result<(), Error> {
    let mut previous = None;
    let mut partitions = 0;
    let iceberg = matches!(config.partitions, Partitions::Iceberg);
    sort_table_into(config, |total, batch| {
        let limit = total.div_ceil(parts as u64).max(1);
        let projected = output.physical.project(&batch)?;
        let Some(converter) = &converter else {
            return output.run(&projected, 0, batch.num_rows(), limit, &[], iceberg);
        };
        let values = config
            .partition_keys
            .iter()
            .map(|key| config.partitions.transform(&batch, key))
            .collect::<Result<Vec<_>, _>>()?;
        let keys = converter.convert_columns(&values).map_err(encode_error)?;
        let mut start = 0;
        while start < batch.num_rows() {
            let current = keys.row(start);
            if previous
                .as_ref()
                .is_none_or(|last: &arrow::row::OwnedRow| last.row() != current)
            {
                partitions += 1;
                layout.check_partitions(partitions)?;
                output.close()?;
                previous = Some(current.owned());
            }
            let mut end = start + 1;
            while end < batch.num_rows() && keys.row(end) == current {
                end += 1;
            }
            output.run(&projected, start, end, limit, &values, iceberg)?;
            start = end;
        }
        Ok(())
    })?;
    output.close()
}

fn plain_output(
    request: &mut TableRequest,
    part: Option<i32>,
    output: &mut Output<'_>,
    cancel: &AtomicBool,
) -> Result<(), Error> {
    for ordinal in part.unwrap_or(1)..=part.unwrap_or(request.parts) {
        request.part = ordinal;
        let reader = crate::record_batches(request)?;
        output.open(ordinal as u64, Vec::new())?;
        for batch in reader {
            if cancel.load(Ordering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let batch = output.physical.project(&batch.map_err(encode_error)?)?;
            output.append(&batch)?;
        }
        output.close()?;
    }
    Ok(())
}

pub(crate) fn validate_destination(root: &Path) -> Result<(), Error> {
    let name = root
        .to_str()
        .ok_or_else(|| Error::InvalidLayout("table location must be UTF-8".into()))?;
    if root.file_name().is_none()
        || name.contains(['?', '#'])
        || name.chars().any(char::is_control)
        || name.contains("://")
        || name.starts_with("\\\\")
        || name.starts_with("//")
        || root.components().any(|component| match component {
            std::path::Component::ParentDir => true,
            std::path::Component::Normal(part) => part.as_encoded_bytes().contains(&b':'),
            std::path::Component::Prefix(prefix) => {
                !matches!(prefix.kind(), std::path::Prefix::Disk(_)) || !root.is_absolute()
            }
            _ => false,
        })
    {
        return Err(Error::InvalidLayout(
            "expected a local table directory without parent traversal".into(),
        ));
    }
    for path in root.ancestors().filter(|p| !p.as_os_str().is_empty()) {
        #[cfg(target_os = "macos")]
        if matches!(path.to_str(), Some("/tmp" | "/var" | "/etc")) {
            continue;
        }
        if let Ok(attr) = path.symlink_metadata()
            && attr.file_type().is_symlink()
        {
            return Err(Error::InvalidLayout(format!(
                "symlink in table path: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

const OWNER: &str = "benchbox-datagen/local-table/v1:";

pub(crate) fn owner(root: &Path) -> Result<String, Error> {
    let marker = root.join(".benchbox-owner");
    if marker
        .symlink_metadata()
        .is_ok_and(|m| m.is_file() && m.len() == (OWNER.len() + 32) as u64)
    {
        let text = fs::read_to_string(marker).map_err(write_error)?;
        if let Some(id) = text.strip_prefix(OWNER)
            && id.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Ok(id.to_owned());
        }
    }
    Err(Error::InvalidLayout(
        "refusing a nonempty, unowned table directory".into(),
    ))
}

fn data_directory(root: &Path) -> Result<(String, tempfile::TempDir), Error> {
    let marker = root.join(".benchbox-owner");
    if !root.exists() {
        fs::create_dir_all(root).map_err(write_error)?;
    }
    if !marker.try_exists().map_err(write_error)?
        && fs::read_dir(root).map_err(write_error)?.next().is_none()
    {
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut tmp = tempfile::NamedTempFile::new_in(parent).map_err(write_error)?;
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(write_error)?;
        id[6] = (id[6] & 0x0f) | 0x40;
        id[8] = (id[8] & 0x3f) | 0x80;
        write!(tmp, "{OWNER}{:032x}", u128::from_be_bytes(id)).map_err(write_error)?;
        tmp.as_file().sync_all().map_err(write_error)?;
        if let Err(error) = tmp.persist_noclobber(&marker)
            && error.error.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(write_error(error));
        }
    }
    let id = owner(root)?;
    let dir = tempfile::Builder::new()
        .prefix("data-")
        .rand_bytes(24)
        .tempdir_in(root)
        .map_err(write_error)?;
    Ok((id, dir))
}

pub fn stage_table(
    request: &OutputRequest,
    name: &str,
    format: TableFormat,
    part: Option<i32>,
    cancel: &AtomicBool,
) -> Result<String, Error> {
    let iceberg = format == TableFormat::Iceberg;
    let mut source = TableRequest {
        benchmark: request.benchmark,
        table: name.to_owned(),
        scale_factor: request.scale_factor,
        part: part.unwrap_or(1),
        parts: request.parts,
        seed: request.seed,
        options: request.options.clone(),
    };
    let (table, seed) = validated_table(&source)?;
    if request.format != Format::Parquet || request.compression_level.is_some() {
        return Err(Error::InvalidLayout(
            "table files require Parquet compression without a level".into(),
        ));
    }
    if part.is_some() && request.parts == 1 {
        return Err(Error::PartSelectionNeedsParts(1));
    }
    for (requested, spec) in &request.layout.tables {
        if request.benchmark.table(requested)? != table
            || spec.hive_partitioning
            || spec.parquet.has_unimplemented_options()
        {
            return Err(Error::InvalidLayout(format!(
                "provide only the layout for {table}, without Hive path options or unsupported Parquet settings"
            )));
        }
    }
    let layout = validate_layout(
        request.benchmark,
        request.format,
        &request.options,
        &request.layout,
    )?
    .remove(table);
    let keys = layout
        .as_ref()
        .map_or(&[][..], |l| l.partition_by.as_slice());
    let ordered = layout
        .as_ref()
        .is_some_and(|l| !l.sort.is_empty() || l.clustering.is_some() || !keys.is_empty());
    if part.is_some() && ordered {
        return Err(Error::InvalidLayout(
            "independent parts cannot guarantee global order or partitioning".into(),
        ));
    }
    let unsplit = !ordered && !generate::splittable(source.benchmark, table, source.scale_factor);
    let skip = unsplit && source.part != 1;
    if unsplit {
        source.part = 1;
        source.parts = 1;
    }
    let schema = generate::schema(source.benchmark, table, &source.options);
    let converter = if keys.is_empty() {
        None
    } else {
        let fields = keys
            .iter()
            .map(|key| partition::data_type(&schema, key, iceberg).map(SortField::new))
            .collect::<Result<Vec<_>, _>>()?;
        Some(RowConverter::new(fields).map_err(encode_error)?)
    };
    let physical = physical::plan(&schema, keys, iceberg)?;
    let compression = request.compression.unwrap_or_default();
    let group_rows = layout.as_ref().and_then(|l| l.row_group_rows);
    let spec = layout
        .as_ref()
        .map(|l| serde_json::from_str::<Value>(&l.spec_json))
        .transpose()
        .map_err(encode_error)?;
    let contract = json!({"version":1, "writer":env!("CARGO_PKG_VERSION"), "benchmark":source.benchmark.name(), "table":table,
        "scale_factor":source.scale_factor,"seed":seed,"parts":request.parts,"whole_table":unsplit,"format":if iceberg {"iceberg"} else {"delta"},
        "options_hash":digest(format!("{:?}", source.options).as_bytes()), "schema":physical.logical, "layout":spec,
        "layout_hash":layout.as_ref().map(|l| &l.hash), "compression":compression.name(), "ordered":ordered});
    validate_destination(&request.output_dir)?;
    if request.output_dir.is_relative() {
        validate_destination(&std::path::absolute(&request.output_dir).map_err(write_error)?)?;
    }
    if cancel.load(Ordering::Relaxed) {
        return Err(Error::Cancelled);
    }
    let (id, directory) = data_directory(&request.output_dir)?;
    let (workers, buffered) = thread_counts(request.threads);
    let mut output = Output {
        dir: directory.path(),
        physical,
        compression,
        group_rows,
        encoders: EncoderThreads::new(workers).map_err(write_error)?,
        files: Vec::new(),
        active: None,
    };
    if let Some(layout) = layout.as_ref().filter(|_| ordered) {
        let slices = generate::plan(
            source.benchmark,
            table,
            source.scale_factor,
            None,
            seed,
            &source.options,
        );
        let config = SortConfig {
            benchmark: source.benchmark,
            table,
            scale_factor: source.scale_factor,
            options: &source.options,
            slices: &slices,
            partition_keys: keys,
            partitions: if iceberg {
                Partitions::Iceberg
            } else {
                Partitions::Delta
            },
            sort_keys: &layout.sort,
            clustering: layout.clustering.as_ref(),
            spill_parent: directory.path(),
            workers: buffered,
            window: buffered,
            sort_workers: workers,
            cancel,
        };
        ordered_output(&config, layout, converter, request.parts, &mut output)?;
    } else if !skip {
        plain_output(&mut source, part, &mut output, cancel)?;
    }
    let files = std::mem::take(&mut output.files);
    drop(output);
    if cancel.load(Ordering::Relaxed) {
        return Err(Error::Cancelled);
    }
    let basename = directory.path().file_name().unwrap().to_str().unwrap();
    let mut fields = serde_json::Map::new();
    fields.insert("contract".into(), contract);
    fields.insert("owner".into(), Value::from(id));
    fields.insert("directory".into(), Value::from(basename));
    fields.insert("part".into(), Value::from(part));
    fields.insert("count".into(), Value::from(files.len()));
    fields.insert("files".into(), Value::Array(files));
    let receipt = Value::Object(fields).to_string();
    let mut manifest = tempfile::NamedTempFile::new_in(directory.path()).map_err(write_error)?;
    manifest
        .write_all(receipt.as_bytes())
        .map_err(write_error)?;
    manifest.as_file().sync_all().map_err(write_error)?;
    manifest
        .persist_noclobber(directory.path().join("receipt.json"))
        .map_err(write_error)?;
    let mut stamp =
        File::create_new(directory.path().join(".receipt-sha256")).map_err(write_error)?;
    stamp
        .write_all(digest(receipt.as_bytes()).as_bytes())
        .map_err(write_error)?;
    stamp.sync_all().map_err(write_error)?;
    let _ = directory.keep();
    Ok(receipt)
}
