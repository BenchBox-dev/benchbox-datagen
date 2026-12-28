import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen

DATA = Path(__file__).parent / "data"
TABLE = "tpcds_sales_returns_obt"


def goldens():
    return json.loads((DATA / "tpcds_obt_sf0.01_sha256.json").read_text())["modes"]


@pytest.mark.parametrize("mode,columns", [("full", 715), ("minimal", 424)])
def test_parquet_has_the_columns_types_and_row_counts_of_the_reference(tmp_path, mode, columns):
    stats = benchbox_datagen.write_source_files(
        "tpcds_obt", 0.01, tmp_path, threads=2, options={"dimension_mode": mode}
    )
    assert [Path(s.path).name for s in stats] == [f"{TABLE}.parquet", f"{TABLE}_manifest.json"]
    assert stats[0].bytes == (tmp_path / f"{TABLE}.parquet").stat().st_size
    table = pq.read_table(tmp_path / f"{TABLE}.parquet")
    expected = goldens()[mode]
    assert table.num_rows == expected["rows_total"] == stats[0].rows
    assert table.num_columns == columns
    assert set(table.schema.types) <= {pa.int32(), pa.decimal128(15, 2), pa.string(), pa.date32()}
    by_channel = table.column("channel").to_pylist()
    assert {c: by_channel.count(c) for c in set(by_channel)} == expected["rows_by_channel"]
    assert by_channel.count("store") + by_channel.count("web") + by_channel.count("catalog") == table.num_rows
    assert table.column("has_return").to_pylist().count("Y") == expected["rows_with_returns"]
    manifest = json.loads((tmp_path / f"{TABLE}_manifest.json").read_text())
    assert manifest["column_count"] == columns
    assert manifest["rows_by_channel"] == expected["rows_by_channel"]
    assert manifest["output_file"] == f"{TABLE}.parquet"
    assert manifest["output_files"] == [{"file": f"{TABLE}.parquet", "rows": stats[0].rows, "bytes": stats[0].bytes}]
    assert manifest["file_size_bytes"] == stats[0].bytes
    assert not list(tmp_path.glob(f"{TABLE}.parquet.*"))


def test_channels_select_and_order_the_rows(tmp_path):
    benchbox_datagen.write_source_files(
        "tpcds_obt", 0.01, tmp_path, options={"channels": ["web", "store"], "dimension_mode": "minimal"}
    )
    channels = pq.read_table(tmp_path / f"{TABLE}.parquet", columns=["channel"]).column(0).to_pylist()
    assert channels == ["web"] * channels.count("web") + ["store"] * channels.count("store")
    assert 0 < channels.count("web") < channels.count("store")
    manifest = json.loads((tmp_path / f"{TABLE}_manifest.json").read_text())
    assert manifest["channels"] == ["web", "store"]
    assert manifest["coverage"]["enforced"] is False


def test_delimited_output_has_no_header_and_empty_fields_for_nulls(tmp_path):
    stats = benchbox_datagen.write_source_files(
        "tpcds_obt", 0.01, tmp_path, options={"format": "dat", "channels": ["catalog"], "dimension_mode": "minimal"}
    )
    lines = (tmp_path / f"{TABLE}.dat").read_text().splitlines()
    assert len(lines) == stats[0].rows == goldens()["minimal"]["rows_by_channel"]["catalog"]
    assert all(line.startswith("catalog|") and line.count("|") == 423 for line in lines)
    assert any("||" in line for line in lines)


def test_output_does_not_depend_on_the_thread_count(tmp_path):
    outputs = []
    for threads in (1, 3):
        out = tmp_path / str(threads)
        benchbox_datagen.write_source_files(
            "tpcds_obt", 0.01, out, threads=threads, options={"dimension_mode": "minimal"}
        )
        outputs.append((out / f"{TABLE}.parquet").read_bytes())
    assert outputs[0] == outputs[1]


def test_discarding_the_output_writes_nothing(tmp_path):
    stats = benchbox_datagen.write_source_files(
        "tpcds_obt", 0.01, tmp_path / "out", threads=2, options={"discard_output": True, "dimension_mode": "minimal"}
    )
    assert len(stats) == 1
    assert stats[0].rows == goldens()["minimal"]["rows_total"]
    assert stats[0].bytes > 0
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    "options,message",
    [
        ({"dimension_mode": "wide"}, "unknown mode"),
        ({"channels": ["store", "mail"]}, "unknown channel"),
        ({"channels": ["store", "store"]}, "listed twice"),
        ({"channels": "store"}, "list of channel names"),
        ({"format": "csv"}, "unknown format"),
        ({"compression": "lz4"}, "unknown compression"),
        ({"discard_output": 1}, "must be a bool"),
        ({"rows": 10}, "unknown option"),
    ],
)
def test_invalid_options_are_rejected(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.write_source_files("tpcds_obt", 0.01, tmp_path, options=options)
    assert list(tmp_path.iterdir()) == []


def test_scale_factors_follow_tpcds_rules(tmp_path):
    with pytest.raises(ValueError, match="whole numbers"):
        benchbox_datagen.write_source_files("tpcds_obt", 2.5, tmp_path)
    with pytest.raises(ValueError, match="positive finite"):
        benchbox_datagen.write_source_files("tpcds_obt", 0, tmp_path)


def test_tpcds_obt_is_not_a_table_benchmark():
    with pytest.raises(ValueError, match="generated as source files"):
        benchbox_datagen.table_names("tpcds_obt")
    with pytest.raises(ValueError, match="no row counts"):
        benchbox_datagen.row_counts("tpcds_obt", 1)
    with pytest.raises(ValueError, match="takes no options"):
        benchbox_datagen.write_source_files("tpcdi", 3, "unused", options={"format": "dat"})


def test_requested_parts_are_listed_in_order_and_hold_every_row(tmp_path):
    options = {"dimension_mode": "minimal"}
    stats = benchbox_datagen.write_source_files("tpcds_obt", 0.01, tmp_path, options=options, parts=3)
    data = stats[:-1]
    assert [Path(s.path).name for s in data] == [f"{TABLE}.{n}.parquet" for n in (1, 2, 3)]
    assert [pq.read_metadata(s.path).num_rows for s in data] == [s.rows for s in data]
    assert sum(s.rows for s in data) == goldens()["minimal"]["rows_total"]
    manifest = json.loads((tmp_path / f"{TABLE}_manifest.json").read_text())
    assert [(f["file"], f["rows"]) for f in manifest["output_files"]] == [(Path(s.path).name, s.rows) for s in data]
    with pytest.raises(ValueError, match="parts must be at least 1"):
        benchbox_datagen.write_source_files("tpcds_obt", 0.01, tmp_path, parts=0)
    (tmp_path / "used").mkdir()
    (tmp_path / "used" / f"{TABLE}.1.parquet").write_text("mine")
    with pytest.raises(OSError, match="empty output directory"):
        benchbox_datagen.write_source_files("tpcds_obt", 0.01, tmp_path / "used", options=options, parts=2)
    assert [(p.name, p.read_text()) for p in (tmp_path / "used").iterdir()] == [(f"{TABLE}.1.parquet", "mine")]
