use std::collections::BTreeMap;

use crate::Error;

const MANIFEST: &str = include_str!("../../../contracts/output_contracts.txt");
const IDS: &str = include_str!("output_contract_ids.txt");
const RELEASED: &str = include_str!("../../../tests/data/released_output_contracts.json");

pub type ReleasedContracts = BTreeMap<String, BTreeMap<String, BTreeMap<String, String>>>;

fn cases() -> impl Iterator<Item = (&'static str, &'static str, &'static str)> {
    MANIFEST.lines().filter_map(|line| {
        let mut fields = line.splitn(3, '\t');
        Some((fields.next()?, fields.next()?, fields.next()?))
    })
}

fn benchmarks() -> impl Iterator<Item = &'static str> {
    let mut previous = None;
    cases().filter_map(move |(benchmark, _, _)| {
        (previous.replace(benchmark) != Some(benchmark)).then_some(benchmark)
    })
}

fn benchmark_name(name: &str) -> Result<&'static str, Error> {
    benchmarks()
        .find(|benchmark| benchmark.eq_ignore_ascii_case(name))
        .ok_or_else(|| Error::UnknownBenchmark(name.to_owned()))
}

/// The golden cases of the benchmark `name` names, case-insensitively, as `(case, digest)` pairs.
///
/// A case is one frozen golden or query-text digest of the benchmark's output. Adding a case never
/// changes another case's digest, so a consumer checks that the cases it relies on are present
/// with equal digests.
pub fn output_contract_manifest(
    name: &str,
) -> Result<impl Iterator<Item = (&'static str, &'static str)>, Error> {
    let benchmark = benchmark_name(name)?;
    Ok(cases()
        .filter(move |(candidate, _, _)| *candidate == benchmark)
        .map(|(_, case, digest)| (case, digest)))
}

fn ids() -> impl Iterator<Item = (&'static str, &'static str)> {
    IDS.lines().filter_map(|line| line.split_once(' '))
}

/// The SHA-256 of the benchmark's manifest: each case and digest sorted by case and written as
/// `<case>\t<digest>\n`. It changes whenever any case is added, changed or removed, so it is for
/// display and logging; compatibility checks use the manifest.
pub fn output_contract(name: &str) -> Result<&'static str, Error> {
    let benchmark = benchmark_name(name)?;
    Ok(ids()
        .find(|(candidate, _)| *candidate == benchmark)
        .map(|(_, id)| id)
        .expect("every benchmark with a manifest has an id"))
}

/// The output contract id of every benchmark, table benchmarks and source-files benchmarks alike.
pub fn output_contracts() -> impl Iterator<Item = (&'static str, &'static str)> {
    ids()
}

/// The manifest of every released version, as `{version: {benchmark: {case: digest}}}`.
pub fn released_output_contracts() -> ReleasedContracts {
    serde_json::from_str(RELEASED).expect("the released manifests are committed JSON")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Benchmark, TPCDI, TPCDS_OBT};
    use sha2::{Digest, Sha256};

    fn is_digest(id: &str) -> bool {
        id.len() == 64
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }

    fn id_of(manifest: impl Iterator<Item = (&'static str, &'static str)>) -> String {
        let mut sha = Sha256::new();
        for (case, digest) in manifest {
            sha.update(format!("{case}\t{digest}\n"));
        }
        sha.finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    #[test]
    fn every_benchmark_has_a_manifest_and_an_id_that_hashes_it() {
        let mut expected: Vec<&str> = Benchmark::all()
            .map(|benchmark| benchmark.name())
            .filter(|name| *name != "wide_fixture")
            .chain([TPCDI, TPCDS_OBT])
            .collect();
        expected.sort_unstable();
        let ids: Vec<(&str, &str)> = output_contracts().collect();
        assert_eq!(
            ids.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            expected
        );
        for (name, id) in &ids {
            assert!(is_digest(id), "{name}");
            assert_eq!(output_contract(name), Ok(*id));
            let manifest: Vec<_> = output_contract_manifest(name).unwrap().collect();
            assert!(!manifest.is_empty() && manifest.iter().all(|(_, digest)| is_digest(digest)));
            assert!(manifest.is_sorted_by_key(|(case, _)| *case));
            assert_eq!(id_of(manifest.into_iter()), *id, "{name}");
        }
    }

    #[test]
    fn lookup_ignores_case_and_rejects_unknown_names() {
        assert_eq!(output_contract("TPCH"), output_contract("tpch"));
        assert!(matches!(
            output_contract("nosuch"),
            Err(Error::UnknownBenchmark(name)) if name == "nosuch"
        ));
        assert!(output_contract_manifest("nosuch").is_err());
    }

    #[test]
    fn released_manifests_are_committed() {
        let released = released_output_contracts();
        assert!(!released.is_empty());
        assert!(
            released
                .values()
                .all(|benchmarks| benchmarks.contains_key("tpch"))
        );
    }
}
