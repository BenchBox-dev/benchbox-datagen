const MAX_BOUND: u64 = 1 << 63;
const U32_RANGE: u64 = 1 << 32;

pub fn tsbs_query_draw(
    seed: u64,
    query_id: &str,
    dataset_hours: u64,
    duration_hours: u64,
    hosts: u64,
    regions: u64,
) -> Result<(u64, u64, u64), &'static str> {
    if dataset_hours == 0 || duration_hours == 0 {
        return Err("TSBS dataset and query duration must be positive");
    }
    let offset = dataset_hours.saturating_sub(duration_hours).max(1);
    validate_bounds([offset, hosts, regions])?;
    let mut rng = Pcg64::for_query(seed, query_id);
    Ok((
        rng.bounded(offset),
        rng.bounded(hosts),
        rng.bounded(regions),
    ))
}

pub fn nyctaxi_query_draw(
    seed: u64,
    query_id: &str,
    dataset_days: u64,
    duration_days: u64,
    zones: u64,
) -> Result<(u64, u64), &'static str> {
    if duration_days == 0 {
        return Err("NYC Taxi query duration must be positive");
    }
    let offset = dataset_days.saturating_sub(duration_days).max(1);
    validate_bounds([offset, zones])?;
    let mut rng = Pcg64::for_query(seed, query_id);
    Ok((rng.bounded(offset), rng.bounded(zones)))
}

fn validate_bounds<const N: usize>(bounds: [u64; N]) -> Result<(), &'static str> {
    if bounds
        .into_iter()
        .all(|bound| (1..=MAX_BOUND).contains(&bound))
    {
        Ok(())
    } else {
        Err("draw bounds must be in 1..=2^63")
    }
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

fn seed_sequence(seed: u64, query_crc: u32) -> [u64; 4] {
    fn hash_pool_word(word: u32, multiplier: &mut u32) -> u32 {
        let keyed = word ^ *multiplier;
        *multiplier = multiplier.wrapping_mul(0x931e_8875);
        let product = keyed.wrapping_mul(*multiplier);
        product ^ (product >> 16)
    }

    let low = seed as u32;
    let high = (seed >> 32) as u32;
    let entropy = if high == 0 {
        [low, query_crc, 0, 0]
    } else {
        [low, high, query_crc, 0]
    };
    let mut multiplier = 0x43b0_d7e5;
    let mut pool = entropy.map(|word| hash_pool_word(word, &mut multiplier));
    for source in 0..pool.len() {
        let word = pool[source];
        for (destination, slot) in pool.iter_mut().enumerate() {
            if source != destination {
                let mixed = slot
                    .wrapping_mul(0xca01_f9dd)
                    .wrapping_sub(hash_pool_word(word, &mut multiplier).wrapping_mul(0x4973_f715));
                *slot = mixed ^ (mixed >> 16);
            }
        }
    }

    let mut multiplier = 0x8b51_f9dd_u32;
    let mut words = pool.into_iter().cycle().map(|word| {
        let keyed = word ^ multiplier;
        multiplier = multiplier.wrapping_mul(0x58f3_8ded);
        let product = keyed.wrapping_mul(multiplier);
        u64::from(product ^ (product >> 16))
    });
    std::array::from_fn(|_| words.next().unwrap() | (words.next().unwrap() << 32))
}

struct Pcg64 {
    state: u128,
    increment: u128,
    cached_high: Option<u32>,
}

impl Pcg64 {
    fn for_query(seed: u64, query_id: &str) -> Self {
        let [state_high, state_low, stream_high, stream_low] =
            seed_sequence(seed, crc32(query_id.as_bytes()));
        let initial_state = (u128::from(state_high) << 64) | u128::from(state_low);
        let stream = (u128::from(stream_high) << 64) | u128::from(stream_low);
        let increment = (stream << 1) | 1;
        let mut rng = Self {
            state: increment.wrapping_add(initial_state),
            increment,
            cached_high: None,
        };
        rng.step();
        rng
    }

    fn step(&mut self) {
        self.state = self
            .state
            .wrapping_mul(0x2360_ed05_1fc6_5da4_4385_df64_9fcc_f645)
            .wrapping_add(self.increment);
    }

    fn next_u64(&mut self) -> u64 {
        self.step();
        let xorshifted = ((self.state >> 64) ^ self.state) as u64;
        xorshifted.rotate_right((self.state >> 122) as u32)
    }

    fn next_u32(&mut self) -> u32 {
        if let Some(high) = self.cached_high.take() {
            return high;
        }
        let word = self.next_u64();
        self.cached_high = Some((word >> 32) as u32);
        word as u32
    }

    fn bounded(&mut self, bound: u64) -> u64 {
        match bound {
            1 => 0,
            U32_RANGE => u64::from(self.next_u32()),
            2..U32_RANGE => {
                let threshold = U32_RANGE % bound;
                loop {
                    let product = u64::from(self.next_u32()) * bound;
                    if u64::from(product as u32) >= threshold {
                        return product >> 32;
                    }
                }
            }
            _ => {
                let threshold = bound.wrapping_neg() % bound;
                loop {
                    let product = u128::from(self.next_u64()) * u128::from(bound);
                    if product as u64 >= threshold {
                        return (product >> 64) as u64;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_BOUND, U32_RANGE, nyctaxi_query_draw, tsbs_query_draw};

    #[test]
    fn tsbs_dynamic_query_replay() {
        assert_eq!(tsbs_query_draw(0, "by-region", 24, 1, 1, 4), Ok((15, 0, 1)));
        assert_eq!(
            tsbs_query_draw(4_294_967_297, "by-region", 72, 1, 7, 4),
            Ok((10, 6, 2))
        );
    }

    #[test]
    fn taxi_dynamic_query_replay_and_same_day() {
        assert_eq!(
            nyctaxi_query_draw(4_294_967_297, "zone-detail", 366, 30, 15),
            Ok((155, 12))
        );
        assert_eq!(nyctaxi_query_draw(42, "zone-detail", 1, 30, 15), Ok((0, 8)));
        assert_eq!(nyctaxi_query_draw(42, "zone-detail", 0, 30, 15), Ok((0, 8)));
    }

    #[test]
    fn numpy_1_26_4_boundary_vectors() {
        assert_eq!(tsbs_query_draw(0, "by-region", 1, 8, 7, 4), Ok((0, 4, 1)));
        assert_eq!(
            tsbs_query_draw(u64::MAX, "café", U32_RANGE + 1, 1, U32_RANGE + 1, U32_RANGE),
            Ok((2_915_204_456, 2_824_824_651, 1_465_502_680))
        );
        assert_eq!(
            nyctaxi_query_draw(42, "top-routes", MAX_BOUND + 1, 1, 15),
            Ok((6_246_161_733_169_485_717, 9))
        );
    }

    #[test]
    fn numpy_1_26_4_rejection_vectors_preserve_draw_order() {
        assert_eq!(
            tsbs_query_draw(0, "by-region", (1 << 31) + 2, 1, 7, 4),
            Ok((905_510_540, 1, 1))
        );
        assert_eq!(
            tsbs_query_draw(2, "by-region", 8, 1, (1 << 62) + 1, 4),
            Ok((4, 3_317_772_770_525_251_466, 0))
        );
    }

    #[test]
    fn invalid_durations_and_bounds_are_rejected() {
        for (dataset, duration, hosts, regions) in [
            (0, 1, 7, 4),
            (24, 0, 7, 4),
            (24, 1, 0, 4),
            (24, 1, 7, 0),
            (24, 1, MAX_BOUND + 1, 4),
            (24, 1, 7, MAX_BOUND + 1),
            (MAX_BOUND + 2, 1, 7, 4),
        ] {
            assert!(tsbs_query_draw(0, "by-region", dataset, duration, hosts, regions).is_err());
        }
        for (dataset, duration, zones) in [
            (1, 0, 15),
            (1, 1, 0),
            (1, 1, MAX_BOUND + 1),
            (MAX_BOUND + 2, 1, 15),
        ] {
            assert!(nyctaxi_query_draw(0, "zone-detail", dataset, duration, zones).is_err());
        }
    }
}
