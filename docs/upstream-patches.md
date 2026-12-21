# Carried upstream patches

| Patch | Fork commit | Upstream PR |
| :--- | :--- | :--- |
| `tpcdsgen`: let callers supply the `Scaling` used by a `Session` (`Scaling::with_row_counts`, `SessionBuilder::with_scaling`; 73 changed lines) | [`b4b072b`](https://github.com/BenchBox-dev/tpcgen-rs/commit/b4b072b3f3ceb9f2979382beb96b3a27051b57b1) on `BenchBox-dev/tpcgen-rs` branch `v4.0.0-scaling-override` (upstream `v4.0.0` plus the PR commit and nothing else) | [datafusion-contrib/tpcgen-rs#677](https://github.com/datafusion-contrib/tpcgen-rs/pull/677) |
| `tpchgen`: keep four distinct suppliers per part at fractional scale factors (`select_part_supplier`; 65 added and 6 removed lines including tests) | [`12a75b6`](https://github.com/BenchBox-dev/tpcgen-rs/commit/12a75b68cd25dc076e0dd9f0feb360795ef3eec0) on `BenchBox-dev/tpcgen-rs` branch `v4.0.0-supplier-bridge` (upstream `v4.0.0` plus the PR commit and nothing else) | [datafusion-contrib/tpcgen-rs#679](https://github.com/datafusion-contrib/tpcgen-rs/pull/679) |

Upstream TPC generators are Apache-2.0 and pinned to exact versions. Send fixes
upstream rather than maintaining a divergent fork. The root [Cargo.toml](../Cargo.toml) pins `tpcdsgen`, `tpcdsgen-arrow` and `tpchgen` to those commits through
`[patch.crates-io]`; the library uses the first patch for TPC-DS scale factors below 1.
Building the sdist needs network access to fetch these SHA-pinned Git patches when
they are not already cached.
Rule for removal: when a released upstream `tpcdsgen` or `tpchgen` contains the change, bump
the exact version requirement, delete the corresponding `[patch.crates-io]` entries, regenerate `Cargo.lock`
and `THIRD_PARTY_LICENSES`, and re-run the [TPC-DS parity matrix and the TPC-H goldens](validation-and-goldens.md#oracle-parity). A
carried patch stays at or below about 200 changed lines, is pinned by commit SHA and is never
merged into a divergent fork.

The `tpchgen` patch changes `partsupp` and `lineitem` (`l_suppkey`) only where the upstream
supplier step `int(S / 4) + (part - 1) / S` (`S = int(10,000 * SF)` suppliers) satisfies
`k * step % S == 0` for some `k` in 1..=3; there two of a part's four supplier slots
coincided and the table carried a duplicate `(ps_partkey, ps_suppkey)`. For those parts the
nearest step (`+1`, `-1`, `+2`, ...) with four distinct suppliers is used. Every other part
keeps its step, so every other scale factor stays byte-identical to unpatched `tpchgen` and
to the bundled `dbgen`. At or above BenchBox's minimum scale factor 0.01 only `S` in
102, 105, ..., 240 (every third value from 102 to 240, where 231, 234, 237, and 240 are
affected when `int(200,000 * SF) > 20 * S`, i.e., scale factors 0.0102 up to `< 0.0241`
with `int(10,000 * SF)` in that set) change; scale factors with `S < 100` are below that minimum.
`tpch_skew` `partsupp` follows `tpch`; its `lineitem` draws `l_suppkey` independently.
Results cached for the changed scale factors must be kept apart from results generated
without the patch.
