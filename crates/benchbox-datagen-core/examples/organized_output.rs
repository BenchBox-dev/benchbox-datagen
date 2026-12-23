use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use benchbox_datagen_core::{
    ClusteringMethod, ClusteringSpec, Compression, Format, GeneratorOptions, LayoutSpec,
    OutputRequest, PartitionKey, SortKey, TableLayoutSpec, write_benchmark_cancellable,
    write_tables_cancellable,
};

struct Case {
    benchmark: &'static str,
    table: &'static str,
    sort: &'static [&'static str],
    partition: &'static [&'static str],
    cluster: Option<(ClusteringMethod, &'static [&'static str])>,
}

const fn sorted(
    benchmark: &'static str,
    table: &'static str,
    sort: &'static [&'static str],
    partition: &'static [&'static str],
) -> Case {
    Case {
        benchmark,
        table,
        sort,
        partition,
        cluster: None,
    }
}

const fn clustered(
    benchmark: &'static str,
    table: &'static str,
    method: ClusteringMethod,
    columns: &'static [&'static str],
) -> Case {
    Case {
        benchmark,
        table,
        sort: &[],
        partition: &[],
        cluster: Some((method, columns)),
    }
}

const CASES: [Case; 11] = [
    sorted(
        "tpch",
        "lineitem",
        &["l_shipdate"],
        &["l_returnflag", "l_linestatus"],
    ),
    clustered(
        "tpcds",
        "store_sales",
        ClusteringMethod::ZOrder,
        &["ss_sold_date_sk", "ss_item_sk"],
    ),
    sorted(
        "ssb",
        "lineorder",
        &["lo_orderdate", "lo_orderkey", "lo_linenumber"],
        &[],
    ),
    clustered(
        "tpch_skew",
        "lineitem",
        ClusteringMethod::Hilbert,
        &["l_shipdate", "l_partkey"],
    ),
    sorted("h2odb", "trips", &["pickup_datetime"], &[]),
    sorted("vector_search", "vectors", &["category", "id"], &[]),
    sorted(
        "coffeeshop",
        "order_lines",
        &["order_date", "order_id"],
        &["region"],
    ),
    sorted(
        "clickbench",
        "hits",
        &["CounterID", "EventDate", "UserID", "EventTime", "WatchID"],
        &[],
    ),
    clustered(
        "joinorder_synthetic",
        "cast_info",
        ClusteringMethod::ZOrder,
        &["movie_id", "person_id"],
    ),
    sorted("amplab", "uservisits", &["visitDate", "sourceIP"], &[]),
    clustered(
        "tsbs_devops",
        "cpu",
        ClusteringMethod::Hilbert,
        &["time", "hostname"],
    ),
];

fn layout(case: &Case) -> LayoutSpec {
    let mut spec = TableLayoutSpec {
        sort: case.sort.iter().map(|name| SortKey::new(*name)).collect(),
        clustering: case.cluster.map(|(method, columns)| ClusteringSpec {
            method,
            columns: columns.iter().map(|name| (*name).to_owned()).collect(),
        }),
        partition_by: case
            .partition
            .iter()
            .map(|name| PartitionKey::identity(*name))
            .collect(),
        ..Default::default()
    };
    if !case.partition.is_empty() {
        spec.hive_partitioning = true;
        spec.drop_partition_columns = Some(true);
    }
    spec.parquet.row_group_rows = Some(122_880);
    LayoutSpec {
        tables: [(case.table.to_owned(), spec)].into(),
    }
}

fn tree_bytes(dir: &Path, spill: bool) -> u64 {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| {
            let is_spill = entry
                .file_name()
                .to_string_lossy()
                .starts_with(".benchbox-sort-");
            match entry.metadata() {
                Ok(meta) if meta.is_dir() => tree_bytes(&entry.path(), spill && !is_spill),
                Ok(meta) if !spill => meta.len(),
                _ => 0,
            }
        })
        .sum()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 6 {
        eprintln!(
            "usage: organized_output BENCHMARK SCALE plain|organized THREADS EMPTY_DIR [TABLE|all] [digest]"
        );
        std::process::exit(2);
    }
    let case = CASES
        .iter()
        .find(|case| case.benchmark == args[1])
        .expect("a certified benchmark");
    let organized = args[3] == "organized";
    let dir = PathBuf::from(&args[5]);
    let table = args.get(6).map_or(case.table, String::as_str);
    let request = OutputRequest {
        benchmark: case.benchmark.parse().expect("benchmark"),
        scale_factor: args[2].parse().expect("scale factor"),
        format: Format::Parquet,
        compression: Some(Compression::Zstd),
        compression_level: None,
        threads: NonZeroUsize::new(args[4].parse().expect("thread count")),
        parts: 1,
        seed: None,
        options: GeneratorOptions::default(),
        output_dir: dir.clone(),
        layout: if organized {
            layout(case)
        } else {
            LayoutSpec::default()
        },
        digests: args.get(7).is_some_and(|arg| arg == "digest"),
    };

    let done = AtomicBool::new(false);
    let peak_spill = AtomicU64::new(0);
    let peak_total = AtomicU64::new(0);
    let (stats, wall) = thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                peak_spill.fetch_max(tree_bytes(&dir, true), Ordering::Relaxed);
                peak_total.fetch_max(tree_bytes(&dir, false), Ordering::Relaxed);
                thread::sleep(Duration::from_millis(50));
            }
        });
        let cancel = AtomicBool::new(false);
        let start = Instant::now();
        let stats = if table == "all" {
            write_benchmark_cancellable(&request, &cancel)
        } else {
            write_tables_cancellable(&request, &[table.to_owned()], &cancel)
        };
        let wall = start.elapsed().as_secs_f64();
        done.store(true, Ordering::Relaxed);
        (stats.expect("write tables"), wall)
    });
    println!(
        "{} sf={} {} threads={} wall_s={wall:.3} rows={} bytes={} peak_spill={} peak_dir={}",
        args[1],
        args[2],
        args[3],
        args[4],
        stats.iter().map(|file| file.rows).sum::<u64>(),
        stats.iter().map(|file| file.bytes).sum::<u64>(),
        peak_spill.load(Ordering::Relaxed),
        peak_total.load(Ordering::Relaxed),
    );
    for file in stats.iter().filter(|file| file.sha256.is_some()) {
        println!(
            "{} {} {} {}",
            file.sha256.as_deref().unwrap_or_default(),
            file.path.strip_prefix(&dir).unwrap_or(&file.path).display(),
            file.rows,
            file.bytes,
        );
    }
}
