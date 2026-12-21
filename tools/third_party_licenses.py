import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "THIRD_PARTY_LICENSES"


TPC_DERIVED = [
    (
        "crates/benchbox-datagen-core/src/tpcds_update/columns.rs",
        "generated from tools/column_list.txt of the TPC-DS 4.0.0 kit (the column list mkheader turns into dsdgen's columns.h)",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/dims.rs",
        "the scaling.dst row-count weights (row_spec, source_table_rows), the zip-to-GMT offset table (GMT_OFFSETS) and dimension source-table generators ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/scd.rs",
        "slowly-changing dimension source-table generators ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/orders.rs",
        "purchase, catalog order and web order source-table generators ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/plan.rs",
        "update-date selection and per-day row scaling ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/calendar.rs",
        "calendar and date routines ported from dsdgen, reading calendar.dst",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/ctx.rs",
        "join-key and catalog-page routines ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/rng.rs",
        "random-stream seeding by column number ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/out.rs",
        "field formatting of dsdgen's row printers",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcds_update/mod.rs",
        "refresh-set file layout and delete files ported from dsdgen",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/lexer.rs",
        "the dsqgen keyword table (keywords.c KeyWords[]) and the template tokenizer, ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/parser.rs",
        "the query template grammar (qgen.y), ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/eval.rs",
        "template expression evaluation (EvalRandomExpr and its helpers in eval.c), ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/rng.rs",
        "the random-number stream, genrand_key, genrand_integer and makeKeyPermutation (genrand.c, permute.c), ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/idx.rs",
        "the reader for the tpcds.idx distribution index format (dist.c), ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/date.rs",
        "date parsing, Julian-day and calendar routines (date.c), ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/dsqgen/mod.rs",
        "dsqgen stream generation, template ordering and seeding (qgen_main.c), ported from the TPC-DS 4.0.0 kit",
    ),
    (
        "crates/benchbox-datagen-core/src/qgen.rs",
        "qgen query parameter generation and the TPC-H query defaults, ported from the TPC-H kit",
    ),
]

TPC_DI_DERIVED = [
    (
        "crates/benchbox-datagen-core/src/tpcdi/schema_gen.rs",
        "generated from tpc-di-schema.xml of the TPC-DI tools distribution (TPC-DI_Tools_v1.1.0.zip): table and generator definitions",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcdi/props_gen.rs",
        "generated from tpc-di-schema.xml of the TPC-DI tools distribution: scale properties",
    ),
    (
        "crates/benchbox-datagen-core/src/tpcdi/dicts_gen.rs",
        "generated from tpc-di-schema.xml of the TPC-DI tools distribution: the list of embedded dictionaries",
    ),
    (
        "crates/benchbox-datagen-core/data/tpcdi/dicts/",
        "the 20 dictionary files tpc-di-schema.xml references, copied unchanged from PDGF/dicts of the TPC-DI tools distribution and embedded in the library; the tpc-e/ files come from the TPC-E data, Family-Names.dict and Given-Names.dict ship with PDGF (Copyright (c) bankmark UG (haftungsbeschraenkt)), see crates/benchbox-datagen-core/data/tpcdi/README.md",
    ),
]


def tpc_derived_notice() -> str:
    source = ROOT / "crates" / "benchbox-datagen-core" / "src"
    listed = {ROOT / path for path, _ in TPC_DERIVED}
    unlisted = sorted(
        str(path.relative_to(ROOT))
        for directory in (source / "tpcds_update", source / "dsqgen")
        for path in directory.glob("*.rs")
        if path not in listed
    )
    if unlisted:
        raise SystemExit(f"TPC-derived files missing from TPC_DERIVED in tools/third_party_licenses.py: {unlisted}")
    attribution_doc = "docs/tpc-derived-files.md"
    attribution = (ROOT / attribution_doc).read_text(encoding="utf-8")
    for path, _ in TPC_DERIVED + TPC_DI_DERIVED:
        if not (ROOT / path).exists():
            raise SystemExit(f"the TPC-derived lists name a missing path: {path}")
        if f"`{path}`" not in attribution:
            raise SystemExit(f"{attribution_doc} does not list the TPC-derived path {path}")
    entries = "\n".join(f"- {path}: {what}" for path, what in TPC_DERIVED + TPC_DI_DERIVED)
    return (
        "================================================================================\n"
        "TPC-DERIVED FILES in benchbox-datagen (TPC-DS 4.0.0, TPC-H and TPC-DI kits)\n\n"
        "The following files are derived from the TPC-DS 4.0.0 kit (dsdgen, dsqgen, their\n"
        "distribution files and column list), the TPC-H kit (qgen) and the TPC-DI tools\n"
        "distribution (DIGen), Works covered by the TPC legal notice above. The notice\n"
        "applies to them:\n\n"
        f"{entries}\n"
    )


def tpc_notice(packages: dict, seen: set[str]) -> str:
    package = next(packages[pid] for pid in seen if packages[pid]["name"] == "tpcdsgen")
    source = Path(package["manifest_path"]).parent / "data" / "calendar.dst"
    lines = source.read_text().splitlines()
    end = next(index for index, line in enumerate(lines) if line.startswith("-- Contributors:"))
    notice = "\n".join(line.removeprefix("--").strip() and line.removeprefix("-- ").rstrip() for line in lines[:end]).strip()
    return (
        "================================================================================\n"
        f"TPC LEGAL NOTICE from {package['name']} {package['version']} (data/calendar.dst)\n\n{notice}\n"
    )


def render() -> str:
    licences = subprocess.run(
        ["cargo", "about", "generate", "--locked", "about.hbs"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--locked", "--format-version", "1"],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    packages = {package["id"]: package for package in metadata["packages"]}
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    roots = [package_id for package_id, package in packages.items() if package["name"] == "benchbox-datagen-py"]
    seen: set[str] = set()
    pending = list(roots)
    while pending:
        package_id = pending.pop()
        if package_id in seen:
            continue
        seen.add(package_id)
        for dep in nodes[package_id]["deps"]:
            if any(kind["kind"] is None for kind in dep["dep_kinds"]):
                pending.append(dep["pkg"])
    notices = []
    for package_id in sorted(seen, key=lambda pid: (packages[pid]["name"], packages[pid]["version"])):
        package = packages[package_id]
        if package["source"] is None:
            continue
        directory = Path(package["manifest_path"]).parent
        for notice in sorted(directory.glob("NOTICE*")):
            notices.append(
                f"================================================================================\n"
                f"NOTICE from {package['name']} {package['version']}\n\n{notice.read_text().strip()}\n"
            )
    notices.append(tpc_notice(packages, seen))
    notices.append(tpc_derived_notice())
    return licences.rstrip() + "\n\n" + "\n".join(notices)


def main() -> int:
    text = render()
    if any(entity in text for entity in ("&quot;", "&#x27;", "&lt;", "&gt;", "&amp;")):
        print("licence text contains HTML entities; the template must not escape it", file=sys.stderr)
        return 1
    if sys.argv[1:] == ["--check"]:
        if OUTPUT.read_text() != text:
            print("THIRD_PARTY_LICENSES is out of date; run python tools/third_party_licenses.py", file=sys.stderr)
            return 1
        return 0
    OUTPUT.write_text(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
