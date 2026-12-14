use std::collections::HashSet;
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;

use arrow::array::{Array, Int64Array, StringArray};
use benchbox_datagen_core::{
    Benchmark, Format, GeneratorOptions, OutputRequest, TableRequest, key_ranges, record_batches,
    row_counts, table_schema, write_benchmark,
};
use sha2::{Digest, Sha256};

fn joinorder() -> Benchmark {
    "joinorder_synthetic".parse().unwrap()
}

const TABLES: [&str; 21] = [
    "kind_type",
    "company_type",
    "info_type",
    "role_type",
    "comp_cast_type",
    "link_type",
    "title",
    "name",
    "company_name",
    "keyword",
    "char_name",
    "cast_info",
    "movie_companies",
    "movie_info",
    "movie_info_idx",
    "movie_keyword",
    "movie_link",
    "person_info",
    "complete_cast",
    "aka_name",
    "aka_title",
];

const GOLDENS: &[(&str, &str, &str, &str)] = &[
    (
        "tbl",
        "0.01",
        "kind_type",
        "423b4c5a6c22eb51945fed746610520b07dc6c84219cf2c6b1b8a676e1ce439e",
    ),
    (
        "tbl",
        "0.01",
        "company_type",
        "27f13bddd29d5f8921bbc9710d95c4454cc5e072bc4c1288d8a312a2260e5a26",
    ),
    (
        "tbl",
        "0.01",
        "info_type",
        "4232fb4595f66c947ac3280e3b1be01831196974e9a8384c1f4a5b2b7dd9e766",
    ),
    (
        "tbl",
        "0.01",
        "role_type",
        "2afc2b0dc30042bb5920be6feabd13de79423a144c18efba07c5d9a5ac224100",
    ),
    (
        "tbl",
        "0.01",
        "comp_cast_type",
        "4948ebae6805ccbfab6192f22d51d2a38969d5349ad45bb6927d99fdae869878",
    ),
    (
        "tbl",
        "0.01",
        "link_type",
        "12d359eb45298ac80ab7d914c8b5e23480b7e4f34cf29ec51e072446156da968",
    ),
    (
        "tbl",
        "0.01",
        "title",
        "9875a6147f87992361f64104d190df512281db9df4e42bc3790f63d7485cf301",
    ),
    (
        "tbl",
        "0.01",
        "name",
        "c94fd397d853ae54755bca9c35103a05c85d25fadffcceab5ba569c33ea5305d",
    ),
    (
        "tbl",
        "0.01",
        "company_name",
        "17df4261c28c931bec81ca28e4d0d1e88fd6ee5d4532a6e75414f5ea67015c98",
    ),
    (
        "tbl",
        "0.01",
        "keyword",
        "2e565d00c74443fd7691aee189cd6c724887b9281f2ce247f57df1caaf8bf8f7",
    ),
    (
        "tbl",
        "0.01",
        "char_name",
        "24179a72462266ef2176f1e04e77561bea9d92786e8021e1beff51313ec5bbb3",
    ),
    (
        "tbl",
        "0.01",
        "cast_info",
        "80423f7d5d22cde9bcdef3e6c0e9fa21c2e08e3a2e33e20fdf1983acb02cba9b",
    ),
    (
        "tbl",
        "0.01",
        "movie_companies",
        "47e4e847fce28a23a8cb07f6724982a88b4bfe8983b2fdfcbb73313035d98f8d",
    ),
    (
        "tbl",
        "0.01",
        "movie_info",
        "43b46e5d0e68c8e8c74a286ffacfcbc692e68eca87613993895fcc3a1225f732",
    ),
    (
        "tbl",
        "0.01",
        "movie_info_idx",
        "b519fdeb48075632265e606cecb70f479c74c7694cde818d47a6a1ff9cd5fc3c",
    ),
    (
        "tbl",
        "0.01",
        "movie_keyword",
        "ce76ee2faf2c9bd28369d51b2055ee3a520b8fd0639ce751f7f2af6a3f6cb5fd",
    ),
    (
        "tbl",
        "0.01",
        "movie_link",
        "4da8e7c9fb9d15d197f88a2ff88f8f27e46289df3300a877887a6e51db6a9efb",
    ),
    (
        "tbl",
        "0.01",
        "person_info",
        "e8440b043e748f7de7b083ef8cda42de5ca85a1e3c692e27b5fe9e376229a774",
    ),
    (
        "tbl",
        "0.01",
        "complete_cast",
        "8df50d1c80a664a12979490f0cfde9f76579234972a9cc1de87d040f3dd1d40d",
    ),
    (
        "tbl",
        "0.01",
        "aka_name",
        "3aa94d55dd83cc732ab3dc3272c35a044c0a9c51c8a5cd51575200312e7584de",
    ),
    (
        "tbl",
        "0.01",
        "aka_title",
        "27e0fce0709dbf2394a92048148405a37f8a2e1f9f69b31d9ddbb5347b4872be",
    ),
    (
        "tbl",
        "0.1",
        "kind_type",
        "423b4c5a6c22eb51945fed746610520b07dc6c84219cf2c6b1b8a676e1ce439e",
    ),
    (
        "tbl",
        "0.1",
        "company_type",
        "27f13bddd29d5f8921bbc9710d95c4454cc5e072bc4c1288d8a312a2260e5a26",
    ),
    (
        "tbl",
        "0.1",
        "info_type",
        "4232fb4595f66c947ac3280e3b1be01831196974e9a8384c1f4a5b2b7dd9e766",
    ),
    (
        "tbl",
        "0.1",
        "role_type",
        "2afc2b0dc30042bb5920be6feabd13de79423a144c18efba07c5d9a5ac224100",
    ),
    (
        "tbl",
        "0.1",
        "comp_cast_type",
        "4948ebae6805ccbfab6192f22d51d2a38969d5349ad45bb6927d99fdae869878",
    ),
    (
        "tbl",
        "0.1",
        "link_type",
        "12d359eb45298ac80ab7d914c8b5e23480b7e4f34cf29ec51e072446156da968",
    ),
    (
        "tbl",
        "0.1",
        "title",
        "cd6ea6d7352e2ffacb259546998c4f52d72df9ec8769ef66717bb5c93d1d56aa",
    ),
    (
        "tbl",
        "0.1",
        "name",
        "b3c179b28a6977d041e5c31db509108c45fe33089b23eb0a156d44ce68c10cd0",
    ),
    (
        "tbl",
        "0.1",
        "company_name",
        "6bee81dba9a0e0fae31e2e4a45086e3de3aae28d95d6009a2a03a655456c3e76",
    ),
    (
        "tbl",
        "0.1",
        "keyword",
        "525cd1c647b143c20b4f03e8fc7d463e4eaf3ed266e13f3cbcf0671bdbf12515",
    ),
    (
        "tbl",
        "0.1",
        "char_name",
        "f2d5a8dc84c1b99e91fc754456588f2c726cb3600427e29ab34de08855b55883",
    ),
    (
        "tbl",
        "0.1",
        "cast_info",
        "5298a73fb7911cc169137ced2ffe47fca845805a47acdc09c1ad1f1633103715",
    ),
    (
        "tbl",
        "0.1",
        "movie_companies",
        "53d52414880af7b5c4090329d049848f818dd127c823b61a8d9fda6be9a36610",
    ),
    (
        "tbl",
        "0.1",
        "movie_info",
        "8cde9cddf81e05fd6b0a6bb6392771ba5c0f9e88519f4515a32f92d888e8c163",
    ),
    (
        "tbl",
        "0.1",
        "movie_info_idx",
        "702b1d9c76fcc6f2b81fea93cfffc9567dbbe626a8bb73ed72b4c75e89f66ff1",
    ),
    (
        "tbl",
        "0.1",
        "movie_keyword",
        "76ef26deb43b4016d9e91f1f86183abe13838c0440728aa6315c88a690dfb2b5",
    ),
    (
        "tbl",
        "0.1",
        "movie_link",
        "90d31ccc360e4a1622e892852ecfd4c61cbfd4bc72ab1d5b74d4b3ee39576e73",
    ),
    (
        "tbl",
        "0.1",
        "person_info",
        "3d21e27217b8530c0b9399b5649d035f73ab6761fd5a4ac3b13a3bc2ff8aaffd",
    ),
    (
        "tbl",
        "0.1",
        "complete_cast",
        "052aeed2625487fae282091bc93b790b37ff90131026c81dbdd825f4ab50a6b6",
    ),
    (
        "tbl",
        "0.1",
        "aka_name",
        "6a154c96cbe25598f36176505508cfeae827dc1a868fd5a1475e4939977dde61",
    ),
    (
        "tbl",
        "0.1",
        "aka_title",
        "1c23bf9a331dde8c59f4ab4ceef9415e78445e49224767efb220c77c482986b5",
    ),
    (
        "parquet",
        "0.01",
        "kind_type",
        "24b5165b3bf1c148d14dbaa3cceca24d61b54f97de9399e5d0d89a3d5e661c8c",
    ),
    (
        "parquet",
        "0.01",
        "company_type",
        "ad55baf734593b529f63dcc9cd5b00ac7dcdb8e697b4c6dbef56a3c34182d438",
    ),
    (
        "parquet",
        "0.01",
        "info_type",
        "d8796df4573a13fb043de48c81d7cc1eb1c1d7c1ba96eeb9503ff4e49cf00aef",
    ),
    (
        "parquet",
        "0.01",
        "role_type",
        "72a7683d818b1b3b5d56a2fd22cfe35cd8e64dbe69e50b40f15d910ce232b25a",
    ),
    (
        "parquet",
        "0.01",
        "comp_cast_type",
        "c2071602d0976bb1fdb87c83d32c9e28a507f1d458ad03ed460f6d36b98267d6",
    ),
    (
        "parquet",
        "0.01",
        "link_type",
        "648038e11c9cdf9f67eef00b24a197dffe40a097d8f1f5ce667d49da8607d93a",
    ),
    (
        "parquet",
        "0.01",
        "title",
        "ceff34ca36447d34985220c94214350c76a92dd03e6e60c500da928b495d8f66",
    ),
    (
        "parquet",
        "0.01",
        "name",
        "aa8eb535f2705f3b771cfa0fe0c7a61e8ee7d040c3441c875132e7fa2ae4704e",
    ),
    (
        "parquet",
        "0.01",
        "company_name",
        "b86f45ddb1a2b95208448c079b22d9c5af6b5344cce854c9225c94ea6440a641",
    ),
    (
        "parquet",
        "0.01",
        "keyword",
        "01b9e0dd510f33e4be20ecb3fb6f79f0aeac8e13c55de2d30478822f4242ad45",
    ),
    (
        "parquet",
        "0.01",
        "char_name",
        "24b0b9e4d8bd76bded46750eadf866cbb27b27f25da1cdb9f094ffc636cbaf87",
    ),
    (
        "parquet",
        "0.01",
        "cast_info",
        "e5a3b2916c4f926ecd57298d23bd2d19dc1d170cb302ed303847dc762cd8e64e",
    ),
    (
        "parquet",
        "0.01",
        "movie_companies",
        "d851acd11d79ac87a3a4d1bb7bd8592ba8350406da485787bf5ddb589e055e74",
    ),
    (
        "parquet",
        "0.01",
        "movie_info",
        "e973f5c84ae3c9ed6dff8f22822227cdfe4b1215e0f1061c7756e7d428ae3a18",
    ),
    (
        "parquet",
        "0.01",
        "movie_info_idx",
        "43d95380627622ca6ac2a1cca51ff9974821cc7636087cceb255cba32369246c",
    ),
    (
        "parquet",
        "0.01",
        "movie_keyword",
        "fc2a8cd04ee9770a303044d908e5626434cc53b291cc1df6f47817cae909a8eb",
    ),
    (
        "parquet",
        "0.01",
        "movie_link",
        "23a0ba47688ee9e1735e64e17b8f1728f7af42d3128079b53a2f7e2ff3987f22",
    ),
    (
        "parquet",
        "0.01",
        "person_info",
        "5432e4fc670de39776e54e4e634ce537fd7189e1ce3b02f3ae5292df8257acb8",
    ),
    (
        "parquet",
        "0.01",
        "complete_cast",
        "f9ce2b1e7ce1ff7139a95b6e33f780b08ddf1e0315795d8ef4d32fd4f7ae6b9a",
    ),
    (
        "parquet",
        "0.01",
        "aka_name",
        "7571c48ce1665a3334fd4200ddbbf4c9d65c3d58662ca983f1dc127e435dedf0",
    ),
    (
        "parquet",
        "0.01",
        "aka_title",
        "3839f88b58d11c232dc5a433cc6d73aa2beefc01845fb34418df95fdc7b81778",
    ),
    (
        "parquet",
        "0.1",
        "kind_type",
        "24b5165b3bf1c148d14dbaa3cceca24d61b54f97de9399e5d0d89a3d5e661c8c",
    ),
    (
        "parquet",
        "0.1",
        "company_type",
        "ad55baf734593b529f63dcc9cd5b00ac7dcdb8e697b4c6dbef56a3c34182d438",
    ),
    (
        "parquet",
        "0.1",
        "info_type",
        "d8796df4573a13fb043de48c81d7cc1eb1c1d7c1ba96eeb9503ff4e49cf00aef",
    ),
    (
        "parquet",
        "0.1",
        "role_type",
        "72a7683d818b1b3b5d56a2fd22cfe35cd8e64dbe69e50b40f15d910ce232b25a",
    ),
    (
        "parquet",
        "0.1",
        "comp_cast_type",
        "c2071602d0976bb1fdb87c83d32c9e28a507f1d458ad03ed460f6d36b98267d6",
    ),
    (
        "parquet",
        "0.1",
        "link_type",
        "648038e11c9cdf9f67eef00b24a197dffe40a097d8f1f5ce667d49da8607d93a",
    ),
    (
        "parquet",
        "0.1",
        "title",
        "140695806f417ee866970d618230e6827796df1316eee8588de7267d13bd139e",
    ),
    (
        "parquet",
        "0.1",
        "name",
        "4bdd1c6c371d23ec40c4212b812349945f50f7c2ca077a63194f4e0413cac2e4",
    ),
    (
        "parquet",
        "0.1",
        "company_name",
        "a144734e74031f59b67dab63e052fc395e917fadb1c497a1823d51b5fe72245e",
    ),
    (
        "parquet",
        "0.1",
        "keyword",
        "7ec60f74c437c79f05c8c3b48737f235a84d64103bf5d9726ad49e6cc24e5f12",
    ),
    (
        "parquet",
        "0.1",
        "char_name",
        "6d08c5644ef7253dacd558f628b0408db2dda88c712f6c888bed86bdba5ee54a",
    ),
    (
        "parquet",
        "0.1",
        "cast_info",
        "38805fd1bae7f8df0c1cb09ff602c974ad365763bfe195aa96b5963e6ebd8742",
    ),
    (
        "parquet",
        "0.1",
        "movie_companies",
        "a5a2e16fda006a77abae64cb639ba20a4b31e99064544d482be2bb23e496274f",
    ),
    (
        "parquet",
        "0.1",
        "movie_info",
        "e49d12feb4288c05bef75f7f8a6ed5d6218e9e54639e0b510a577fc01c68b7e5",
    ),
    (
        "parquet",
        "0.1",
        "movie_info_idx",
        "fc2ec55863effd2fbee1ffbf37e9bb01e99e2ff2bda1a7516e045fa566845791",
    ),
    (
        "parquet",
        "0.1",
        "movie_keyword",
        "b7029ee0cb348a240cdaee5d6d32b131a4916caa0aa0682067c8f8bbcd2e73c4",
    ),
    (
        "parquet",
        "0.1",
        "movie_link",
        "5cacbc56ee6f124e49ceb47053d549ba1f98ea9b832bd3793a5ea75c4d0fe54b",
    ),
    (
        "parquet",
        "0.1",
        "person_info",
        "70345bb792d907577d6f43e7d9664034390ea535dfb87bea0c5f0bf26aada3ba",
    ),
    (
        "parquet",
        "0.1",
        "complete_cast",
        "0d84b320971196d33e62bc41596dd25518dfa90221c360b5c70ce4c5674e7b93",
    ),
    (
        "parquet",
        "0.1",
        "aka_name",
        "4c54e58413d336b1d4e4bfa99dfa5efdc686e11cab38b62152a4e4a8d3d4fe1f",
    ),
    (
        "parquet",
        "0.1",
        "aka_title",
        "34d0790e26e9ba744f0f64be3b6c777ccbfb0e28a8ac6a326bc89777e1843bdd",
    ),
];

fn expected_rows(scale_factor: f64) -> Vec<u64> {
    let scaled = |base: u64| ((base as f64 * scale_factor) as u64).max(1);
    vec![
        7,
        4,
        24,
        12,
        4,
        18,
        scaled(500_000) + 60,
        scaled(800_000) + 60,
        scaled(60_000) + 60,
        scaled(24_000) + 60,
        scaled(600_000),
        scaled(7_000_000),
        scaled(520_000),
        scaled(3_000_000),
        scaled(280_000),
        scaled(1_000_000),
        scaled(6_000),
        scaled(600_000),
        scaled(30_000),
        scaled(180_000),
        scaled(80_000),
    ]
}

fn request(
    dir: &Path,
    format: Format,
    threads: Option<usize>,
    parts: i32,
    scale_factor: f64,
    seed: Option<u64>,
) -> OutputRequest {
    OutputRequest {
        benchmark: joinorder(),
        scale_factor,
        format,
        compression: None,
        compression_level: None,
        threads: threads.and_then(NonZeroUsize::new),
        parts,
        seed,
        options: GeneratorOptions::default(),
        output_dir: dir.to_path_buf(),
        layout: Default::default(),
    }
}

fn digests(request: &OutputRequest) -> Vec<(String, String)> {
    write_benchmark(request)
        .unwrap()
        .into_iter()
        .map(|stats| {
            let bytes = fs::read(&stats.path).unwrap();
            let hash = Sha256::digest(&bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            (
                stats
                    .path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                hash,
            )
        })
        .collect()
}

fn table_request(table: &str, scale_factor: f64, seed: Option<u64>) -> TableRequest {
    TableRequest {
        benchmark: joinorder(),
        table: table.to_owned(),
        scale_factor,
        part: 1,
        parts: 1,
        seed,
        options: GeneratorOptions::default(),
    }
}

fn whole_table(table: &str, scale_factor: f64) -> arrow::record_batch::RecordBatch {
    let batches: Vec<_> = record_batches(&table_request(table, scale_factor, None))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

fn int_column(table: &str, scale_factor: f64, column: &str) -> Vec<Option<i64>> {
    let batch = whole_table(table, scale_factor);
    let array = batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    array.iter().collect()
}

fn text_column(table: &str, scale_factor: f64, column: &str) -> Vec<Option<String>> {
    let batch = whole_table(table, scale_factor);
    let array = batch
        .column_by_name(column)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    array.iter().map(|value| value.map(str::to_owned)).collect()
}

#[test]
fn row_counts_follow_the_legacy_scale_rules_at_every_supported_scale() {
    for scale_factor in [0.01, 0.1, 0.5, 1.0, 2.0, 10.0] {
        let counts = row_counts(joinorder(), scale_factor, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            counts.iter().map(|(table, _)| *table).collect::<Vec<_>>(),
            TABLES
        );
        assert_eq!(
            counts.iter().map(|(_, rows)| *rows).collect::<Vec<_>>(),
            expected_rows(scale_factor),
            "sf={scale_factor}"
        );
    }
    let at_one: Vec<u64> = row_counts(joinorder(), 1.0, &GeneratorOptions::Default)
        .unwrap()
        .iter()
        .map(|(_, rows)| *rows)
        .collect();
    assert_eq!(at_one[6], 500_060);
    assert_eq!(at_one[11], 7_000_000);
}

#[test]
fn generated_rows_equal_the_reported_counts_and_schemas() {
    for (table, rows) in row_counts(joinorder(), 0.01, &GeneratorOptions::Default).unwrap() {
        let reader = record_batches(&table_request(table, 0.01, None)).unwrap();
        let schema = table_schema(joinorder(), table, &GeneratorOptions::Default).unwrap();
        assert_eq!(
            arrow::record_batch::RecordBatchReader::schema(&reader),
            schema
        );
        let generated: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(generated as u64, rows, "{table}");
    }
}

#[test]
fn keys_are_dense_and_foreign_keys_stay_inside_their_ranges() {
    let scale_factor = 0.1;
    for table in TABLES {
        let ids: Vec<i64> = int_column(table, scale_factor, "id")
            .into_iter()
            .map(Option::unwrap)
            .collect();
        assert_eq!(ids, (1..=ids.len() as i64).collect::<Vec<_>>(), "{table}");
    }
    let ranges = key_ranges(joinorder(), scale_factor, &GeneratorOptions::Default).unwrap();
    let mut checked = 0;
    for range in ranges.iter().filter(|range| range.column != "id") {
        let observed: Vec<i64> = int_column(range.table, scale_factor, range.column)
            .into_iter()
            .flatten()
            .collect();
        assert!(
            observed
                .iter()
                .all(|value| (range.min..=range.max).contains(value)),
            "{}.{}",
            range.table,
            range.column
        );
        checked += 1;
    }
    assert_eq!(checked, 25);
    let titles: HashSet<i64> = int_column("title", scale_factor, "id")
        .into_iter()
        .flatten()
        .collect();
    for (table, column) in [
        ("cast_info", "movie_id"),
        ("movie_companies", "movie_id"),
        ("movie_info", "movie_id"),
        ("movie_keyword", "movie_id"),
        ("movie_link", "linked_movie_id"),
        ("complete_cast", "movie_id"),
    ] {
        assert!(
            int_column(table, scale_factor, column)
                .into_iter()
                .flatten()
                .all(|value| titles.contains(&value)),
            "{table}.{column}"
        );
    }
}

#[test]
fn planted_golden_entities_are_wired_into_the_first_sixty_relationship_rows() {
    let scale_factor = 0.01;
    let titles = int_column("title", scale_factor, "id").len() as i64;
    let movie_ids = int_column("cast_info", scale_factor, "movie_id");
    for (index, movie) in movie_ids.iter().take(60).enumerate() {
        assert_eq!(*movie, Some(titles - 59 + index as i64));
    }
    let names = text_column("title", scale_factor, "title");
    assert_eq!(
        names[titles as usize - 60].as_deref(),
        Some("Golden Adventure 0")
    );
    let notes = text_column("cast_info", scale_factor, "note");
    assert_eq!(notes[0].as_deref(), Some("(voice) (uncredited)"));
    assert_eq!(notes[2].as_deref(), Some("(producer)"));
    let infos = text_column("movie_info", scale_factor, "info");
    assert_eq!(infos[0].as_deref(), Some("Sweden"));
    assert_eq!(infos[1].as_deref(), Some("Germany"));
    let episodes = int_column("title", scale_factor, "episode_nr");
    assert_eq!(episodes[titles as usize - 60], Some(50));
    assert_eq!(episodes[titles as usize - 59], None);
}

#[test]
fn csv_output_has_no_header_and_writes_nulls_as_empty_fields() {
    let dir = tempfile::tempdir().unwrap();
    write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, 0.01, None)).unwrap();
    let kinds = fs::read_to_string(dir.path().join("kind_type.csv")).unwrap();
    assert!(kinds.starts_with("1,movie\n2,tv series\n"));
    let titles = fs::read_to_string(dir.path().join("title.csv")).unwrap();
    let first = titles.lines().next().unwrap();
    assert_eq!(first.split(',').count(), 12);
    assert!(first.starts_with("1,"));
    let aka = fs::read_to_string(dir.path().join("aka_title.csv")).unwrap();
    assert!(aka.lines().next().unwrap().contains(",,,"));
    assert!(!dir.path().join("title.tbl").exists());
}

#[test]
fn files_are_identical_for_one_four_and_default_threads() {
    for format in [Format::Tbl, Format::Parquet] {
        let runs: Vec<_> = [Some(1), Some(4), None]
            .into_iter()
            .map(|threads| {
                let dir = tempfile::tempdir().unwrap();
                digests(&request(dir.path(), format, threads, 1, 0.1, None))
            })
            .collect();
        assert_eq!(runs[0], runs[1], "{format:?}");
        assert_eq!(runs[0], runs[2], "{format:?}");
    }
}

#[test]
fn delimited_parts_concatenate_to_the_single_file() {
    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(whole.path(), Format::Tbl, Some(2), 1, 0.1, None)).unwrap();
    let stats =
        write_benchmark(&request(split.path(), Format::Tbl, Some(3), 3, 0.1, None)).unwrap();
    for table in TABLES {
        let files: Vec<_> = stats.iter().filter(|stats| stats.table == table).collect();
        assert_eq!(files.len(), 3, "{table}");
        let joined: Vec<u8> = files
            .iter()
            .flat_map(|file| fs::read(&file.path).unwrap())
            .collect();
        assert_eq!(
            joined,
            fs::read(whole.path().join(format!("{table}.csv"))).unwrap(),
            "{table}"
        );
    }
}

#[test]
fn seeds_select_the_stream_and_default_to_42() {
    let hash = |seed| {
        let dir = tempfile::tempdir().unwrap();
        digests(&request(dir.path(), Format::Tbl, Some(2), 1, 0.01, seed))
    };
    assert_eq!(hash(None), hash(Some(42)));
    let other = hash(Some(43));
    let default = hash(None);
    let constant = [
        "kind_type",
        "company_type",
        "info_type",
        "role_type",
        "comp_cast_type",
        "link_type",
        "char_name",
        "movie_link",
    ];
    for (index, table) in TABLES.iter().enumerate() {
        if constant.contains(table) {
            assert_eq!(other[index], default[index], "{table}");
        } else {
            assert_ne!(other[index], default[index], "{table}");
        }
    }
}

#[test]
fn golden_hashes_are_frozen() {
    let mut mismatches: Vec<String> = Vec::new();
    for (format, scale, name) in [
        (Format::Tbl, 0.01, "tbl"),
        (Format::Tbl, 0.1, "tbl"),
        (Format::Parquet, 0.01, "parquet"),
        (Format::Parquet, 0.1, "parquet"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let actual = digests(&request(dir.path(), format, Some(3), 1, scale, None));
        for (file, hash) in actual {
            let table = file.split('.').next().unwrap();
            let expected = GOLDENS
                .iter()
                .find(|(f, s, t, _)| *f == name && *s == scale.to_string() && *t == table);
            if expected.map(|e| e.3) != Some(hash.as_str()) {
                mismatches.push(format!(
                    "    (\"{name}\", \"{scale}\", \"{table}\", \"{hash}\"),"
                ));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "golden mismatches, replace or add these rows:\n{}",
        mismatches.join("\n")
    );
}

fn part_table(
    table: &str,
    scale_factor: f64,
    part: i32,
    parts: i32,
) -> arrow::record_batch::RecordBatch {
    let request = TableRequest {
        part,
        parts,
        ..table_request(table, scale_factor, None)
    };
    let reader = record_batches(&request).unwrap();
    let schema = reader.schema();
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

#[test]
fn generate_table_parts_equal_the_matching_slice_of_the_whole_table() {
    let parts = 3;
    for table in ["title", "cast_info", "movie_info", "aka_name"] {
        let whole = whole_table(table, 0.1);
        let rows = whole.num_rows() as u128;
        for part in 1..=parts {
            let start = (rows * (part as u128 - 1) / parts as u128) as usize;
            let end = (rows * part as u128 / parts as u128) as usize;
            assert_eq!(
                part_table(table, 0.1, part, parts),
                whole.slice(start, end - start),
                "{table} part {part}"
            );
        }
    }
}

#[test]
fn parquet_parts_hold_the_rows_of_the_single_file() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let (whole, split) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write_benchmark(&request(
        whole.path(),
        Format::Parquet,
        Some(2),
        1,
        0.1,
        None,
    ))
    .unwrap();
    let stats = write_benchmark(&request(
        split.path(),
        Format::Parquet,
        Some(3),
        3,
        0.1,
        None,
    ))
    .unwrap();
    let read = |path: &Path| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        reader.map(Result::unwrap).collect::<Vec<_>>()
    };
    for table in TABLES {
        let files: Vec<_> = stats.iter().filter(|stats| stats.table == table).collect();
        assert_eq!(files.len(), 3, "{table}");
        let expected = read(&whole.path().join(format!("{table}.parquet")));
        let schema = expected[0].schema();
        let expected = arrow::compute::concat_batches(&schema, &expected).unwrap();
        let joined: Vec<_> = files.iter().flat_map(|file| read(&file.path)).collect();
        assert_eq!(
            arrow::compute::concat_batches(&schema, &joined).unwrap(),
            expected,
            "{table}"
        );
        assert_eq!(
            files.iter().map(|file| file.rows).sum::<u64>(),
            expected.num_rows() as u64
        );
    }
}

#[test]
fn scale_bounds_are_checked_before_metadata_and_output() {
    for scale in [0.009, 2e12, f64::MAX, f64::INFINITY, f64::NAN] {
        assert!(row_counts(joinorder(), scale, &GeneratorOptions::Default).is_err());
        assert!(key_ranges(joinorder(), scale, &GeneratorOptions::Default).is_err());
        assert!(
            benchbox_datagen_core::table_scales(joinorder(), scale, &GeneratorOptions::Default)
                .is_err()
        );
        assert!(record_batches(&table_request("person_info", scale, None)).is_err());
        let dir = tempfile::tempdir().unwrap();
        assert!(
            write_benchmark(&request(dir.path(), Format::Tbl, Some(1), 1, scale, None)).is_err()
        );
    }
    for scale in [0.01, 1.0, 1e12] {
        assert!(row_counts(joinorder(), scale, &GeneratorOptions::Default).is_ok());
        assert!(key_ranges(joinorder(), scale, &GeneratorOptions::Default).is_ok());
    }
}
