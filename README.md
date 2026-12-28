# benchbox-datagen

Generate reproducible benchmark datasets in Python without running a database.
`benchbox-datagen` is the Rust library that [BenchBox](https://benchbox.dev) uses to generate data.
Use it on its own to write Parquet or delimited files, stream Arrow batches into another program,
or divide a large dataset among workers.

[Documentation](https://benchbox.dev/docs/datagen/index.html) · [Python API](https://benchbox.dev/docs/datagen/reference/python-api.html) · [PyPI](https://pypi.org/project/benchbox-datagen/)

## Quickstart

Install the package in a Python 3.11 or newer environment:

```bash
python -m pip install benchbox-datagen
```

Generate a small TPC-H dataset in a new directory. The writer produces all eight tables
and reports the row count and path of each file. You don't need BenchBox or PyArrow for this example.

```python
import benchbox_datagen as dg

files = dg.write_tables("tpch", scale_factor=0.01, output_dir="data/tpch", format="parquet")
for file in files:
    print(file.table, file.rows, file.path)
```

To check the output or read the first rows, follow the [getting started guide](https://benchbox.dev/docs/datagen/getting-started.html).
If you want to load a database and time queries as well, use the [BenchBox CLI](https://benchbox.dev/docs/reference/cli/datagen.html).

## Supported datasets

<a name="scope"></a>
Choose a [generator](https://benchbox.dev/docs/datagen/generators/index.html) to see its schema, scale factors, options and examples.
Scale factors are workload-specific: the same number does not imply the same number of rows or bytes.

- **Decision support:** [TPC-H](https://benchbox.dev/docs/datagen/generators/tpc-h.html), [TPC-DS](https://benchbox.dev/docs/datagen/generators/tpc-ds.html),
  <a name="tpc-ds-one-big-table"></a>[TPC-DS one big table](https://benchbox.dev/docs/datagen/generators/tpc-ds-obt.html),
  <a name="tpc-h-skew"></a>[TPC-H skew](https://benchbox.dev/docs/datagen/generators/tpch-skew.html) and <a name="ssb"></a>[SSB](https://benchbox.dev/docs/datagen/generators/ssb.html).
- **Data integration:** <a name="tpc-di-source-files"></a>[TPC-DI](https://benchbox.dev/docs/datagen/generators/tpc-di.html) writes staging files for an ETL workflow.
- **Analytics:** <a name="clickbench"></a>[ClickBench](https://benchbox.dev/docs/datagen/generators/clickbench.html),
  <a name="coffeeshop"></a>[CoffeeShop](https://benchbox.dev/docs/datagen/generators/coffeeshop.html),
  <a name="h2odb"></a>[H2ODB](https://benchbox.dev/docs/datagen/generators/h2odb.html),
  <a name="joinorder_synthetic"></a>[synthetic Join Order](https://benchbox.dev/docs/datagen/generators/joinorder-synthetic.html) and <a name="amplab"></a>[AMPLab](https://benchbox.dev/docs/datagen/generators/amplab.html).
- **Transportation and monitoring:** <a name="nyc-taxi"></a>[NYC Taxi](https://benchbox.dev/docs/datagen/generators/nyctaxi.html),
  <a name="flightdata"></a>[FlightData](https://benchbox.dev/docs/datagen/generators/flightdata.html) and <a name="tsbs-devops"></a>[TSBS DevOps](https://benchbox.dev/docs/datagen/generators/tsbs-devops.html).
- **Similarity search:** <a name="vector_search"></a>[Vector Search](https://benchbox.dev/docs/datagen/generators/vector-search.html) generates embeddings and query vectors.

## Writing source files in parts

Use a new or empty directory for a split. For example:

```python
from benchbox_datagen import write_source_files

files = write_source_files("tpcds_obt", 0.01, "obt", options={"dimension_mode": "minimal"}, parts=3)
```

The last OBT result is the manifest. Read the data files in its `output_files` order rather than
scanning the directory. Parquet can rotate sooner to bound memory. For TPC-DI, `parts` splits the six
large historical row files in Batch1, without changing the incremental batches or audit totals.
Omit `parts` to keep the default output.

## Guides

- <a name="python"></a>[Select tables or stream Arrow batches](https://benchbox.dev/docs/datagen/generating-data.html). For files, choose [compression](https://benchbox.dev/docs/datagen/output-formats.html) and [sorting, clustering or partitioning](https://benchbox.dev/docs/datagen/data-layout.html).
- <a name="splitting-into-parts"></a>[Split a dataset](https://benchbox.dev/docs/datagen/distributed-generation.html#splitting-into-parts),
  <a name="writing-selected-parts"></a>[write selected parts](https://benchbox.dev/docs/datagen/distributed-generation.html#writing-selected-parts) or
  <a name="spark"></a>[send batches to Spark](https://benchbox.dev/docs/datagen/distributed-generation.html#spark).
- <a name="deterministic-synthetic-generators"></a>[Reproduce synthetic data](https://benchbox.dev/docs/datagen/reproducibility.html) across thread counts and
  <a name="output-contracts"></a>[check output contracts](https://benchbox.dev/docs/datagen/reference/output-contracts.html) before reusing cached files.
- <a name="query-parameters-and-ordering"></a>[Choose query parameters and ordering](https://benchbox.dev/docs/datagen/reference/query-generation.html#standalone-draws-and-query-ordering) or render
  <a name="tpc-h-query-generation"></a>[TPC-H](https://benchbox.dev/docs/datagen/reference/query-generation.html#tpc-h-render-one-template) and
  <a name="tpc-ds-query-generation"></a>[TPC-DS](https://benchbox.dev/docs/datagen/reference/query-generation.html#tpc-ds-template-assets-and-explicit-values) queries with your own templates and distributions.
- <a name="tpc-ds-refresh-sets"></a>[Generate refresh sets](https://benchbox.dev/docs/datagen/reference/refresh-sets.html) and
  <a name="differences-from-c-dsqgen"></a>[check differences from the reference tools](https://benchbox.dev/docs/datagen/reference/compatibility.html).

## Upstream acknowledgements

Our TPC-H and TPC-DS generators build on the Apache-2.0 crates from
[datafusion-contrib/tpcgen-rs](https://github.com/datafusion-contrib/tpcgen-rs).
Thank you to clflushopt, Andrew Lamb, Kevin Liu and all the project’s contributors.

We submit fixes and improvements to `tpcgen-rs` rather than let our fork diverge.
We keep [local patches](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/docs/upstream-patches.md)
small, pin them to specific commits and remove them once an upstream release includes the change.
Examples include our [TPC-DS scaling override](https://github.com/datafusion-contrib/tpcgen-rs/pull/677),
[TPC-H fix for duplicate suppliers at fractional scales](https://github.com/datafusion-contrib/tpcgen-rs/pull/679) and
[proposal for TPC-DS refresh sets](https://github.com/datafusion-contrib/tpcgen-rs/issues/678).

## Contributing

<a name="development"></a>See [Contributing](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/CONTRIBUTING.md) for development setup,
<a name="layout"></a>[repository layout](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/CONTRIBUTING.md#layout) and testing.
The maintainer guides cover <a name="adding-a-synthetic-generator"></a>[adding a generator](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/docs/adding-a-generator.md),
<a name="carried-upstream-patches"></a>[upstream patches](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/docs/upstream-patches.md) and
<a name="publishing-python-distributions"></a>[publishing distributions](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/docs/releasing.md).

## Licence

The project uses the [MIT licence](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/LICENSE).
The [TPC-derived sources and dictionaries](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/docs/tpc-derived-files.md) ship under the TPC legal notice in
[THIRD_PARTY_LICENSES](https://github.com/BenchBox-dev/benchbox-datagen/blob/main/THIRD_PARTY_LICENSES).
The package does not include TPC query templates or distribution files. Matching reference outputs does not constitute TPC certification.
