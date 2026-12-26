import json
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
BUDGETS_FILE = ROOT / "tools" / "budgets.json"
Column = tuple[str, str]
SEEDS = list(range(42, 47))
EXTENDED_SEEDS = list(range(42, 72))
BUDGET_CLASSES = ("tpch", "tpcds")


@cache
def load_budget_spec() -> dict:
    return json.loads(BUDGETS_FILE.read_text())


def load_plain_budgets(benchmark: str) -> dict[tuple[float, str], tuple[float, int]]:
    rows = load_budget_spec()["plain"][benchmark]
    return {
        (float(scale), fmt): (float(wall), int(rss))
        for scale, formats in rows.items()
        for fmt, (wall, rss) in formats.items()
    }


@dataclass(frozen=True)
class SharedDomain:
    columns: list[str]
    filter: str


@dataclass
class SyntheticConfig:
    name: str
    tables: list[str]
    primary_keys: dict[str, list[str]]
    foreign_keys: list[tuple[str, str, str, str]]
    expected_rows: Callable[[float], dict[str, int]]
    queries: Path | Callable[[], dict[str, str]]
    legacy_generate: Callable[[float, int, Path], None]
    benchbox_schema: Callable[[], dict]
    legacy_generate_options: Callable[[float, int, Path, dict], None] | None = None
    budgets: dict[tuple[float, str], tuple[float, int]] = field(default_factory=dict)
    scale_queries: Callable[[float], dict[str, str]] | None = None
    exclusions: dict[Column, str] = field(default_factory=dict)
    table_exclusions: dict[str, str] = field(default_factory=dict)
    conditional_exclusions: Callable[[dict, dict], dict[Column, str]] | None = None
    conditional_metric_exclusions: Callable[[dict, dict], dict[tuple[str, str, str], str]] | None = None
    shared_domains: dict[str, SharedDomain] = field(default_factory=dict)
    row_digests: dict[str, str] = field(default_factory=dict)
    expected_query_rows: Callable[[float], dict[str, object]] | None = None
    word_domains: Callable[[], dict[Column, list[str]]] | None = None
    legacy_suffix: str = "tbl"
    legacy_delimiter: str = "|"
    legacy_header: bool = False
    legacy_nullstr: str | None = None
    stats_memory_limit: str = "2GB"
    budget_class: str | None = None
    schema_path: Path | None = None
    distribution_scales: tuple[float, ...] = (0.1, 1.0)
    query_scales: tuple[float, ...] = (0.01, 0.1, 1.0)
    verify_scales: tuple[float, ...] = (0.01, 0.1, 1.0, 10.0)

    def __post_init__(self) -> None:
        reasons = [*self.exclusions.values(), *self.table_exclusions.values()]
        if any(not reason.strip() for reason in reasons):
            raise ValueError(f"{self.name}: every exclusion needs a written reason")
        if set(self.primary_keys) != set(self.tables):
            raise ValueError(f"{self.name}: primary_keys must cover exactly the tables")
        if not self.legacy_delimiter or len(self.legacy_delimiter) != 1:
            raise ValueError(f"{self.name}: legacy_delimiter must be one character")
        if self.budget_class and self.budgets:
            raise ValueError(f"{self.name}: give budgets or budget_class, not both")
        if self.budget_class not in (None, *BUDGET_CLASSES):
            raise ValueError(f"{self.name}: budget_class must be one of {BUDGET_CLASSES}")
        if not self.legacy_suffix.strip():
            raise ValueError(f"{self.name}: legacy_suffix must name the legacy file extension")

    def word_columns(self) -> dict[Column, list[str]]:
        return self.word_domains() if self.word_domains else {}

    @property
    def schema_file(self) -> Path:
        return self.schema_path or ROOT / "tests" / "data" / f"{self.name}_arrow_schemas.json"

    def schemas(self) -> dict[str, list[list]]:
        return json.loads(self.schema_file.read_text())

    def query_texts(self, scale_factor: float = 1.0) -> dict[str, str]:
        if self.scale_queries:
            return self.scale_queries(scale_factor)
        if callable(self.queries):
            return self.queries()
        return json.loads(self.queries.read_text())

    def excluded_columns(self, legacy: dict, library_run: dict) -> dict[Column, str]:
        excluded = dict(self.exclusions)
        for table, reason in self.table_exclusions.items():
            for name in library_run["tables"][table]["columns"]:
                excluded[(table, name)] = reason
        if self.conditional_exclusions:
            excluded.update(self.conditional_exclusions(legacy, library_run))
        if any(not reason.strip() for reason in excluded.values()):
            raise ValueError(f"{self.name}: every exclusion needs a written reason")
        return excluded

    def excluded_metrics(self, legacy: dict, library_run: dict) -> dict[tuple[str, str, str], str]:
        excluded = self.conditional_metric_exclusions(legacy, library_run) if self.conditional_metric_exclusions else {}
        if any(not reason.strip() for reason in excluded.values()):
            raise ValueError(f"{self.name}: every exclusion needs a written reason")
        return excluded


def scaled(base: int, scale_factor: float) -> int:
    return max(1, int(base * scale_factor))


def log2_floor(scale_factor: float) -> int:
    return math.floor(math.log2(scale_factor))
