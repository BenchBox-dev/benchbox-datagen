from collections.abc import Sequence
from datetime import datetime
from os import PathLike
from typing import Literal, TypedDict, final, overload

Compression = dict[str, str | int]
Options = dict[str, bool | float | int | str | datetime]
"""Per-benchmark options. For vector_search, scale_factor means about 1.34 GB of raw delimited output
per SF at any `dimensions`: the vectors count divides 1_000_000 * scale_factor by the modeled row
size at `dimensions` relative to 128 (see vector_search_vectors); the 100-row vector_queries table
keeps its count."""
ObtOptions = dict[str, bool | str | Sequence[str]]

class SortKeySpec(TypedDict, total=False):
    column: str
    direction: Literal["asc", "desc"]
    nulls: Literal["first", "last"]

class ClusteringSpec(TypedDict):
    method: Literal["zorder", "hilbert"]
    columns: Sequence[str]

class PartitionKeySpec(TypedDict, total=False):
    column: str
    transform: str

class ParquetLayoutSpec(TypedDict, total=False):
    row_group_rows: int
    data_page_size_bytes: int
    statistics: Literal["none", "chunk", "page"]
    page_index: bool
    bloom_filters: Sequence[str]
    column_encodings: dict[str, str]
    dictionary_columns: dict[str, bool]

class TableLayoutSpec(TypedDict, total=False):
    sort: Sequence[str | SortKeySpec]
    clustering: ClusteringSpec
    partition_by: Sequence[str | PartitionKeySpec]
    hive_partitioning: bool
    drop_partition_columns: bool
    max_open_files: int
    max_partitions: int
    parquet: ParquetLayoutSpec

Layout = dict[str, TableLayoutSpec]

__version__: str

@final
class TableStream:
    def cancel(self) -> None: ...
    @property
    def layout_hash(self) -> str | None: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...

@final
class FileStat:
    table: str
    path: str
    rows: int
    bytes: int
    layout_hash: str | None
    row_groups: int | None
    parquet_writer: str | None
    sha256: str | None

def generate_table(
    benchmark: str,
    table: str,
    scale_factor: float,
    part: int = 1,
    parts: int = 1,
    seed: int | None = None,
    options: Options | None = None,
    *,
    layout: Layout | None = None,
) -> TableStream: ...
def table_names(benchmark: str) -> list[str]: ...
def output_contract(benchmark: str) -> str: ...
def output_contract_manifest(benchmark: str) -> dict[str, str]: ...
def output_contracts() -> dict[str, str]: ...
def released_output_contracts() -> dict[str, dict[str, dict[str, str]]]: ...
def vector_search_vectors(scale_factor: float, dimensions: int) -> int: ...
def row_counts(
    benchmark: str, scale_factor: float, threads: int | None = None, options: Options | None = None
) -> dict[str, int]: ...
def table_scales(
    benchmark: str, scale_factor: float, options: Options | None = None
) -> dict[str, dict[str, int]]: ...
def active_locations(benchmark: str, scale_factor: float) -> dict[str, int]: ...
def key_ranges(
    benchmark: str, scale_factor: float, options: Options | None = None
) -> dict[str, dict[str, tuple[int, int]]]: ...
def part_ranges(
    benchmark: str, scale_factor: float, parts: int, options: Options | None = None
) -> dict[str, list[tuple[int, int]]]: ...
def commit_table(
    output_dir: str | PathLike[str],
    receipts: Sequence[str],
    *,
    expected_version: int,
    replace: Sequence[int] | None = None,
) -> str: ...
def stage_table(
    benchmark: str,
    table: str,
    scale_factor: float,
    output_dir: str | PathLike[str],
    *,
    format: Literal["delta", "iceberg"],
    compression: str | Compression | None = None,
    threads: int | None = None,
    parts: int = 1,
    part: int | None = None,
    seed: int | None = None,
    options: Options | None = None,
    layout: Layout | None = None,
) -> str: ...
def write_tables(
    benchmark: str,
    scale_factor: float,
    output_dir: str | PathLike[str],
    format: str = "parquet",
    compression: str | Compression | None = None,
    threads: int | None = None,
    parts: int = 1,
    seed: int | None = None,
    options: Options | None = None,
    tables: Sequence[str] | None = None,
    part: int | Sequence[int] | None = None,
    layout: Layout | None = None,
    *,
    digests: bool = False,
) -> list[FileStat]: ...
def write_refresh(
    benchmark: str,
    scale_factor: float,
    output_dir: str | PathLike[str],
    sets: int = 1,
    rng_seed: int | None = None,
) -> list[FileStat]: ...
@overload
def write_source_files(
    benchmark: Literal["tpcdi"],
    scale_factor: float,
    output_dir: str | PathLike[str],
    threads: int | None = None,
    *,
    parts: int | None = None,
) -> list[FileStat]: ...
@overload
def write_source_files(
    benchmark: Literal["tpcds_obt"],
    scale_factor: float,
    output_dir: str | PathLike[str],
    threads: int | None = None,
    options: ObtOptions | None = None,
    *,
    parts: int | None = None,
) -> list[FileStat]: ...
@overload
def generate_query(
    benchmark: Literal["tpch"],
    query: str,
    template_text: str,
    distributions_text: str,
    scale_factor: float,
    seed: int | None = None,
    stream: int | None = None,
    default_params: bool = False,
    *,
    permutation: int | None = None,
) -> tuple[str, list[str]]: ...
@overload
def generate_query(
    benchmark: Literal["tpcds"],
    query: str,
    template_text: str,
    distributions_text: bytes | str,
    scale_factor: float,
    seed: int | None = None,
    stream: int | None = None,
    default_params: Literal[False] = False,
    *,
    dialect_text: str,
    parameters: Sequence[tuple[str, str]] | None = None,
) -> tuple[str, dict[str, str], bool]: ...
def tsbs_query_draw(
    seed: int, query_id: str, dataset_hours: int, duration_hours: int, hosts: int, regions: int
) -> tuple[int, int, int]: ...
def nyctaxi_query_draw(
    seed: int, query_id: str, dataset_days: int, duration_days: int, zones: int
) -> tuple[int, int]: ...
def tpcds_query_order(
    items: Sequence[int], *, standard: bool, seed: int | None, random_seed: int
) -> list[int]: ...
def generate_tpcds_streams(
    templates: Sequence[tuple[str, str]],
    dialect_text: str,
    distributions: bytes | str,
    scale_factor: float,
    seed: int | None = None,
    streams: int = 1,
    qualify: bool = False,
) -> tuple[str, list[tuple[int, list[tuple[str, str, list[tuple[str, str]], bool]]]]]: ...
