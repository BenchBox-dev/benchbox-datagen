//! PDGF's random number generators and seeding hierarchy, ported from observed behaviour.
//!
//! PDGF draws every value from `PdgfDefaultRandom`, a counter-based generator: the n-th
//! output is a fixed hash of `seed + n`, so any row can be generated without replaying the
//! rows before it. Seeds nest: project -> table -> field -> update -> row, each level being
//! the hash of the parent seed plus the child id. `java.util.Random` is kept alongside
//! because some PDGF generators use it directly.
//!
//! Java semantics are kept deliberately, quirks included: all arithmetic wraps, `long`
//! values are `i64`, and float-to-int casts saturate.

/// 2^-64, computed as PDGF does (`1.0 / Math.pow(2.0, 64.0)`); exact in binary.
const LONG_TO_DOUBLE_2_POW_64_INV: f64 = 1.0 / 18_446_744_073_709_551_616.0;
/// `(float) LONG_TO_DOUBLE_2_POW_64_INV`; also exact.
const LONG_TO_FLOAT_2_POW_64_INV: f32 = LONG_TO_DOUBLE_2_POW_64_INV as f32;
/// The `int` scale of `nextInt()` and `nextIntSkip`: `Integer.MAX_VALUE` as a double.
const INT_RANGE: f64 = 2_147_483_647.0;

/// PDGF's output hash (`PdgfDefaultRandom.hash`): xor-shift, one multiply, xor-shift.
pub(crate) const fn hash(value: i64) -> i64 {
    let mut v = value as u64;
    v ^= v >> 15;
    v ^= v << 35;
    v ^= v >> 4;
    v = v.wrapping_mul(4_768_777_513_237_032_739);
    v ^= v << 17;
    v ^= v >> 31;
    v ^= v << 8;
    v as i64
}

/// `PdgfDefaultRandom.nextLongForSeed_`: the stateless draw `hash(seed + skip)`.
pub(crate) const fn next_long_for_seed(skip: i64, seed: i64) -> i64 {
    hash(seed.wrapping_add(skip))
}

/// Writes `result` from consecutive hashes of `seed`, `seed + 1`, ... (the static
/// `PdgfDefaultRandom.nextBytes`).
pub(crate) fn next_bytes_for_seed(result: &mut [u8], seed: i64) {
    let mut seed = seed;
    fill_bytes(result, || {
        let value = hash(seed);
        seed = seed.wrapping_add(1);
        value
    });
}

/// Byte layout shared by both `nextBytes` variants: each 8-byte block is the low int then
/// the high int, little-endian. A partial last block uses PDGF's fall-through switch, which
/// starts at byte 1 of the low int when 7 bytes remain, so 7 bytes are not simply the first
/// 7 of a block.
fn fill_bytes(result: &mut [u8], mut draw: impl FnMut() -> i64) {
    let (blocks, tail) = result.as_chunks_mut::<8>();
    for block in blocks {
        *block = (draw() as u64).to_le_bytes();
    }
    if !tail.is_empty() {
        let value = draw() as u64;
        let lo = value as u32;
        let hi = (value >> 32) as u32;
        let ordered = [lo >> 8, lo >> 16, lo >> 24, hi, hi >> 8, hi >> 16, hi >> 24];
        let rest = tail.len();
        for (slot, byte) in tail.iter_mut().zip(&ordered[7 - rest..]) {
            *slot = *byte as u8;
        }
    }
}

/// `PdgfDefaultRandom`: output `n` is `hash(seed + n)`; `current` is the counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PdgfDefaultRandom {
    seed: i64,
    current: i64,
}

impl PdgfDefaultRandom {
    pub(crate) const fn new(seed: i64) -> Self {
        Self {
            seed,
            current: seed,
        }
    }

    pub(crate) fn set_seed(&mut self, seed: i64) {
        *self = Self::new(seed);
    }

    pub(crate) const fn seed(&self) -> i64 {
        self.seed
    }

    /// `reSeed(seed, skip)`: new seed, counter at `seed + skip`.
    pub(crate) fn re_seed(&mut self, seed: i64, skip: i64) {
        self.seed = seed;
        self.current = seed.wrapping_add(skip);
    }

    /// `reSeed(seedSkip)`: keeps the seed, sets the counter outright.
    pub(crate) fn re_seed_counter(&mut self, counter: i64) {
        self.current = counter;
    }

    pub(crate) fn skip(&mut self, count: i64) {
        self.current = self.current.wrapping_add(count);
    }

    /// `next()`: advance the counter by one and hash it.
    fn next(&mut self) -> i64 {
        self.next_skip(1)
    }

    /// `next(skip)`: advance the counter by `skip` and hash it.
    fn next_skip(&mut self, skip: i64) -> i64 {
        self.current = self.current.wrapping_add(skip);
        hash(self.current)
    }

    pub(crate) fn next_long(&mut self) -> i64 {
        self.next()
    }

    pub(crate) fn next_long_skip(&mut self, skip: i64) -> i64 {
        self.next_skip(skip)
    }

    /// `resetAndNextLong`: counter to `seed + skip`, then hash it (no advance).
    pub(crate) fn reset_and_next_long(&mut self, skip: i64) -> i64 {
        self.current = self.seed.wrapping_add(skip);
        hash(self.current)
    }

    /// `seedAndNextLong`: seed to `seed`, counter to `seed + skip`, then hash it.
    pub(crate) fn seed_and_next_long(&mut self, skip: i64, seed: i64) -> i64 {
        self.seed = seed;
        self.current = seed.wrapping_add(skip);
        hash(self.current)
    }

    fn as_double(value: i64) -> f64 {
        value as f64 * LONG_TO_DOUBLE_2_POW_64_INV + 0.5
    }

    /// Uniform in [0, 1].
    pub(crate) fn next_double(&mut self) -> f64 {
        Self::as_double(self.next())
    }

    pub(crate) fn next_double_skip(&mut self, skip: i64) -> f64 {
        Self::as_double(self.next_skip(skip))
    }

    pub(crate) fn next_float(&mut self) -> f32 {
        self.next() as f32 * LONG_TO_FLOAT_2_POW_64_INV + 0.5
    }

    pub(crate) fn next_boolean(&mut self) -> bool {
        self.next() >= 0
    }

    /// `nextInt(n)`: `floor(nextDouble() * n)`; `n` is used as a scale, not validated.
    pub(crate) fn next_int_bounded(&mut self, n: i32) -> i32 {
        (self.next_double() * f64::from(n)).floor() as i32
    }

    /// `nextInt(n, skip)`: quirk, the skip is ignored and the draw is `nextInt(n)`'s.
    pub(crate) fn next_int_bounded_ignoring_skip(&mut self, n: i32, _skip: i64) -> i32 {
        (self.next_double() * f64::from(n)).floor() as i32
    }

    /// `nextInt()`: quirk, built from the raw hash scaled to `Integer.MAX_VALUE` without
    /// the +0.5 centring, so negative outputs occur and the result is in about
    /// (-2^31 / 2, 2^31 / 2).
    pub(crate) fn next_int(&mut self) -> i32 {
        (self.next() as f64 * LONG_TO_DOUBLE_2_POW_64_INV * INT_RANGE).floor() as i32
    }

    /// `nextIntSkip(skip)`: `floor(nextDouble(skip) * Integer.MAX_VALUE)`.
    pub(crate) fn next_int_skip(&mut self, skip: i64) -> i32 {
        (self.next_double_skip(skip) * INT_RANGE).floor() as i32
    }

    /// `next(bits)` as `java.util.Random` subclasses see it: top bits of the low int.
    pub(crate) fn next_bits(&mut self, bits: u32) -> i32 {
        ((self.next() as i32 as u32) >> ((48 - bits) & 31)) as i32
    }

    /// Rejection loop kept as written, including its signed-overflow check.
    pub(crate) fn next_long_limited(&mut self, max: i64) -> i64 {
        loop {
            let bits = self.next();
            let val = bits.wrapping_rem(max);
            if bits.wrapping_sub(val).wrapping_add(max - 1) >= 0 {
                return val;
            }
        }
    }

    /// `nextInts`: fills `ints` with values in `0..=range`, several per drawn long.
    pub(crate) fn next_ints(&mut self, ints: &mut [i32], range: i32) {
        let bits = 32 - range.leading_zeros();
        let modulus = i64::from(range) + 1;
        let per_long = (64 / bits) as usize;
        let mut filled = 0;
        while filled < ints.len() {
            let mut rnd = (self.next() as u64) >> 1;
            for slot in ints[filled..].iter_mut().take(per_long) {
                *slot = (rnd as i64 % modulus) as i32;
                rnd >>= bits;
                filled += 1;
            }
        }
    }

    pub(crate) fn next_bytes(&mut self, result: &mut [u8]) {
        fill_bytes(result, || self.next());
    }
}

/// `java.util.Random`: the 48-bit linear congruential generator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct JavaRandom {
    state: u64,
}

impl JavaRandom {
    const MULTIPLIER: u64 = 0x5_DEEC_E66D;
    const ADDEND: u64 = 0xB;
    const MASK: u64 = (1 << 48) - 1;

    pub(crate) const fn new(seed: i64) -> Self {
        Self {
            state: (seed as u64 ^ Self::MULTIPLIER) & Self::MASK,
        }
    }

    fn next(&mut self, bits: u32) -> i32 {
        self.state = self
            .state
            .wrapping_mul(Self::MULTIPLIER)
            .wrapping_add(Self::ADDEND)
            & Self::MASK;
        (self.state >> (48 - bits)) as i32
    }

    pub(crate) fn next_int(&mut self) -> i32 {
        self.next(32)
    }

    /// `nextInt(bound)`; `bound` must be positive.
    pub(crate) fn next_int_bounded(&mut self, bound: i32) -> i32 {
        assert!(bound > 0, "bound must be positive");
        let mut r = self.next(31);
        let m = bound - 1;
        if bound & m == 0 {
            return ((i64::from(bound) * i64::from(r)) >> 31) as i32;
        }
        let mut u = r;
        loop {
            r = u % bound;
            if u.wrapping_sub(r).wrapping_add(m) >= 0 {
                return r;
            }
            u = self.next(31);
        }
    }

    pub(crate) fn next_long(&mut self) -> i64 {
        (i64::from(self.next(32)) << 32).wrapping_add(i64::from(self.next(32)))
    }

    pub(crate) fn next_boolean(&mut self) -> bool {
        self.next(1) != 0
    }

    pub(crate) fn next_float(&mut self) -> f32 {
        self.next(24) as f32 / (1 << 24) as f32
    }

    pub(crate) fn next_double(&mut self) -> f64 {
        let high = i64::from(self.next(26)) << 27;
        (high + i64::from(self.next(27))) as f64 * (1.0 / (1u64 << 53) as f64)
    }
}

/// The nested seed hierarchy of a PDGF project: each level is `hash(parent + id)`.
pub(crate) const PROJECT_SEED: i64 = 1_234_567_890;

pub(crate) const fn table_seed(project_seed: i64, table_id: i64) -> i64 {
    next_long_for_seed(table_id, project_seed)
}

pub(crate) const fn field_seed(table_seed: i64, field_id: i64) -> i64 {
    next_long_for_seed(field_id, table_seed)
}

pub(crate) const fn update_seed(field_seed: i64, update_id: i64) -> i64 {
    next_long_for_seed(update_id, field_seed)
}

pub(crate) const fn row_seed(update_seed: i64, row_id: i64) -> i64 {
    next_long_for_seed(row_id, update_seed)
}

/// `SeedingStrategy.getGenericSeed`: folds `levels` over `root`.
pub(crate) fn generic_seed(root: i64, levels: &[i64]) -> i64 {
    levels
        .iter()
        .fold(root, |seed, level| next_long_for_seed(*level, seed))
}

/// `StaticHelper.d`: PDGF's obfuscated string constants. Base64 of `ciphertext || key`,
/// where `key` is a big-endian seed whose `nextBytes` stream is xored with the ciphertext.
pub(crate) fn decode_static_string(encoded: &str) -> Option<String> {
    let input = base64_decode(encoded)?;
    let body_len = input.len().checked_sub(8)?;
    let seed = i64::from_be_bytes(input[body_len..].try_into().ok()?);
    let mut stream = vec![0u8; input.len() + 8];
    PdgfDefaultRandom::new(seed).next_bytes(&mut stream);
    let plain: Vec<u8> = input[..body_len]
        .iter()
        .zip(&stream)
        .map(|(cipher, key)| cipher ^ key)
        .collect();
    Some(String::from_utf8_lossy(&plain).into_owned())
}

fn base64_decode(encoded: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(encoded.len() * 3 / 4);
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in encoded.trim_end_matches('=').bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        buffer = (buffer << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Every expected value below was read from DIGen 1.1.0's own PDGF classes (Java 8)
    // called directly; none are computed by this module.

    #[test]
    fn hash_matches_pdgf() {
        assert_eq!(hash(0), 0);
        assert_eq!(hash(1), 8_955_593_053_262_143_041);
        assert_eq!(hash(-1), -6_214_508_365_251_133_440);
        assert_eq!(hash(1_234_567_890), 675_127_108_509_599_539);
    }

    #[test]
    fn default_random_sequence_and_quirks() {
        let mut r = PdgfDefaultRandom::new(PROJECT_SEED);
        assert_eq!(r.next_long(), -1_279_564_457_284_295_916);
        assert_eq!(r.next_double(), 0.949_339_123_751_631_8);
        assert_eq!(r.next_int(), 433_997_687);
        assert_eq!(r.next_int_bounded(100), 31);
        // The skip argument is ignored: this draw advances by one, like nextInt(100).
        assert_eq!(r.next_int_bounded_ignoring_skip(100, 5), 95);
        assert_eq!(r.next_long_skip(7), -702_057_054_923_294_268);
        assert_eq!(r.next_double_skip(3), 0.218_070_053_437_404_93);
        assert!(!r.next_boolean());
        assert_eq!(r.next_float(), 0.620_714_2);
    }

    #[test]
    fn default_random_reseeding() {
        let mut r = PdgfDefaultRandom::new(77);
        let mut bytes = [0u8; 13];
        r.next_bytes(&mut bytes);
        assert_eq!(
            bytes.map(|b| b as i8),
            [-5, -124, -94, 37, 10, -99, 104, 49, 117, 58, -116, -4, 5]
        );
        assert_eq!(next_long_for_seed(3, 5), -2_142_225_245_901_491_704);
        assert_eq!(r.reset_and_next_long(4), -1_727_166_047_224_351_192);
        assert_eq!(r.seed_and_next_long(2, 9), 7_351_989_073_340_957_052);
        r.re_seed(10, 5);
        assert_eq!(r.next_long(), -1_899_697_237_518_015_043);
    }

    #[test]
    fn default_random_helpers() {
        let mut r = PdgfDefaultRandom::new(5);
        assert_eq!(r.next_long_limited(1000), 222);
        assert_eq!(r.next_long_limited(i64::MAX - 5), 8_232_329_685_201_159_770);
        let mut ints = [0i32; 10];
        PdgfDefaultRandom::new(9).next_ints(&mut ints, 99);
        assert_eq!(ints, [5, 60, 32, 7, 58, 80, 96, 59, 2, 26]);
        let mut r = PdgfDefaultRandom::new(9);
        assert_eq!(r.next_int_bounded(1 << 30), 318_986_608);
        assert_eq!(r.next_int_skip(4), 842_997_049);
        let mut bytes = [0u8; 5];
        next_bytes_for_seed(&mut bytes, 100);
        assert_eq!(bytes.map(|b| b as i8), [-126, 125, 120, -36, -32]);
    }

    #[test]
    fn seeding_hierarchy_matches_pdgf() {
        let table = table_seed(PROJECT_SEED, 3);
        let field = field_seed(table, 5);
        let update = update_seed(field, 0);
        let row = row_seed(update, 100);
        assert_eq!(table, 3_728_011_749_638_745_687);
        assert_eq!(field, 8_164_977_120_362_026_590);
        assert_eq!(update, -9_115_606_167_903_881_630);
        assert_eq!(row, -434_188_527_918_512_010);
        assert_eq!(generic_seed(PROJECT_SEED, &[3, 5, 0, 100]), row);
        assert_eq!(generic_seed(PROJECT_SEED, &[]), PROJECT_SEED);
    }

    #[test]
    fn static_strings_decode_to_plaintext() {
        for (encoded, plain) in [
            ("Ew5iqTDeK88zznVvld7C3Qp9NN0=", "ShutdownHook"),
            ("avuVzJzjcup2rnVx/w==", "Node "),
            ("IhlBM3hz51bpUpx0j2AVrRzvoqs=", "initialized "),
            ("wqiI8B0za2zzgA7DIUcShwT1ynjqLgtN", "Project is null!"),
            (
                "IXO9LGqqKVN1LJqLdgAQyirEv51utVT4Y4Ax4iFY",
                "Initializing system...",
            ),
        ] {
            assert_eq!(decode_static_string(encoded).as_deref(), Some(plain));
        }
        assert_eq!(decode_static_string("!!"), None);
        assert_eq!(decode_static_string("AAAA"), None);
    }

    #[test]
    fn java_random_known_vectors() {
        let mut r = JavaRandom::new(42);
        assert_eq!(r.next_int(), -1_170_105_035);
        assert_eq!(r.next_long(), 1_008_396_158_678_580_193);
        assert_eq!(r.next_double(), 0.047_939_305_137_387_644);
        assert_eq!(r.next_int_bounded(100), 25);
        assert!(!r.next_boolean());
        let mut r = JavaRandom::new(0);
        assert_eq!(r.next_int(), -1_155_484_576);
        assert_eq!(r.next_int(), -723_955_400);
        assert_eq!(r.next_long(), 4_437_113_781_045_784_766);
        let mut r = JavaRandom::new(-1);
        assert_eq!(r.next_int_bounded(1000), 913);
        assert_eq!(r.next_int_bounded(1 << 20), 460_914);
        assert_eq!(r.next_float(), 0.012_269_974);
    }
}
