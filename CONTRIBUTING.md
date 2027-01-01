# Contributing to benchbox-datagen

This repository owns the Rust generators, Python extension, parity and acceptance gates,
and the wheel and source-distribution workflows. BenchBox owns the caller-side inputs
and the design ADR (`docs/internal/adr/adr-benchbox-datagen.md` in BenchBox).

## Maintainer guides

- [Adding a synthetic generator](docs/adding-a-generator.md)
- [Deterministic generation and file formats](docs/deterministic-generation.md)
- [Validation, parity, and output goldens](docs/validation-and-goldens.md)
- [Carried upstream patches](docs/upstream-patches.md)
- [Publishing Python distributions](docs/releasing.md)
- [TPC-derived files and distribution policy](docs/tpc-derived-files.md)

## Layout

| Crate | Role |
| :--- | :--- |
| `benchbox-datagen-core` | Generator registry, BenchBox Arrow schemas, row counts, Arrow batch streams and file output |
| `benchbox-datagen-writers` | Parquet and delimited writers |
| `benchbox-datagen-py` | The `benchbox_datagen._native` PyO3 module |

## Development

Use the Rust toolchain declared in [Cargo.toml](Cargo.toml) or newer, and Python 3.11
or newer. From the repository root:

```bash
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
uv venv --python 3.11
uv pip install 'maturin>=1.16,<2' pyarrow pytest
uv run --no-project maturin develop --release --locked
uv run --no-project pytest tests
```

For the tests that replay upstream fixtures, set `BENCHBOX_CHECKOUT` to a BenchBox
checkout at the `BENCHBOX_REF` pin from [CI](.github/workflows/ci.yml). See the
[validation guide](docs/validation-and-goldens.md) for targeted checks and the opt-in
oracle jobs. Run the licence check for changes affecting attribution or dependencies.

## Worktree cleanup

Remove a linked worktree when its work has merged or been abandoned. Keep its branch.
First check that all three of these hold:

- `git -C <path> status --porcelain --ignored` lists only output that can be rebuilt,
  such as `target/` or `.venv/`.
- No process uses the folder (`lsof -a -d cwd | grep <path>`).
- This command prints nothing:

  ```bash
  git -C <path> rev-list $(git -C <path> log -g --format=%H HEAD) --not --branches --tags --remotes
  ```

Git deletes the worktree's own `HEAD` history with the folder. The command lists the
commits that only this history may still hold, for example commits made on a detached
`HEAD` or replaced by an amend. Put any commit you need on a branch before you continue.

Then run `git worktree remove <path>`, without `--force`.
