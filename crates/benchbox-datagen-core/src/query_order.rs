const MT_WORDS: usize = 624;
const MT_OFFSET: usize = 397;

pub fn tpcds_query_order(
    mut items: Vec<i64>,
    standard: bool,
    seed: Option<i64>,
    random_seed: i64,
) -> Vec<i64> {
    if items.len() < 2 {
        return items;
    }
    let indices = (1..items.len()).rev();
    if let (true, Some(seed)) = (standard, seed) {
        for index in indices {
            let i = index as i128;
            let partner = (i128::from(seed) + 17 * i + 7 * i * i).rem_euclid(i + 1) as usize;
            items.swap(index, partner);
        }
    } else {
        let mut rng = PythonMt19937::new(random_seed);
        for index in indices {
            items.swap(index, rng.below(index + 1));
        }
    }
    items
}

struct PythonMt19937 {
    state: [u32; MT_WORDS],
    cursor: usize,
}

impl PythonMt19937 {
    fn new(seed: i64) -> Self {
        let mut state = [0; MT_WORDS];
        let mut previous = 19_650_218_u32;
        state[0] = previous;
        for (index, word) in state.iter_mut().enumerate().skip(1) {
            previous = Self::seed_mix(previous, 1_812_433_253).wrapping_add(index as u32);
            *word = previous;
        }

        let magnitude = seed.unsigned_abs();
        let key = [magnitude as u32, (magnitude >> 32) as u32];
        let key_len = if key[1] == 0 { 1 } else { 2 };
        let mut index = 1;
        for position in 0..MT_WORDS {
            let key_index = position % key_len;
            state[index] = (state[index] ^ Self::seed_mix(state[index - 1], 1_664_525))
                .wrapping_add(key[key_index])
                .wrapping_add(key_index as u32);
            Self::advance_seed_index(&mut state, &mut index);
        }
        for _ in 1..MT_WORDS {
            state[index] = (state[index] ^ Self::seed_mix(state[index - 1], 1_566_083_941))
                .wrapping_sub(index as u32);
            Self::advance_seed_index(&mut state, &mut index);
        }
        state[0] = 1 << 31;
        Self {
            state,
            cursor: MT_WORDS,
        }
    }

    fn seed_mix(word: u32, multiplier: u32) -> u32 {
        (word ^ (word >> 30)).wrapping_mul(multiplier)
    }

    fn advance_seed_index(state: &mut [u32; MT_WORDS], index: &mut usize) {
        *index += 1;
        if *index == MT_WORDS {
            state[0] = state[MT_WORDS - 1];
            *index = 1;
        }
    }

    fn next_word(&mut self) -> u32 {
        if self.cursor == MT_WORDS {
            for index in 0..MT_WORDS {
                let high = self.state[index] & 0x8000_0000;
                let low = self.state[(index + 1) % MT_WORDS] & 0x7fff_ffff;
                let odd_mask = 0_u32.wrapping_sub(low & 1);
                self.state[index] = self.state[(index + MT_OFFSET) % MT_WORDS]
                    ^ ((high | low) >> 1)
                    ^ (odd_mask & 0x9908_b0df);
            }
            self.cursor = 0;
        }
        let mut word = self.state[self.cursor];
        self.cursor += 1;
        word ^= word >> 11;
        word ^= (word << 7) & 0x9d2c_5680;
        word ^= (word << 15) & 0xefc6_0000;
        word ^ (word >> 18)
    }

    fn below(&mut self, bound: usize) -> usize {
        let bits = usize::BITS - bound.leading_zeros();
        loop {
            let candidate = if bits <= 32 {
                u64::from(self.next_word() >> (32 - bits))
            } else {
                let low = u64::from(self.next_word());
                let high = u64::from(self.next_word() >> (64 - bits));
                low | (high << 32)
            };
            if candidate < bound as u64 {
                return candidate as usize;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::tpcds_query_order;

    const INPUT: [i64; 7] = [97, 1, 14, 23, 39, 64, 6];
    const WIDE_SEED: i64 = 4_294_967_297;

    #[test]
    fn frozen_python_and_standard_orders() {
        for (seed, random, standard) in [
            (0, [39, 14, 1, 97, 64, 23, 6], [1, 6, 23, 64, 97, 14, 39]),
            (
                19_620_718,
                [97, 23, 14, 6, 1, 39, 64],
                [1, 6, 39, 64, 23, 97, 14],
            ),
            (
                WIDE_SEED,
                [14, 6, 97, 23, 64, 39, 1],
                [97, 39, 64, 23, 6, 1, 14],
            ),
        ] {
            assert_eq!(
                tpcds_query_order(INPUT.to_vec(), false, Some(-1), seed),
                random
            );
            assert_eq!(
                tpcds_query_order(INPUT.to_vec(), true, Some(seed), -1),
                standard
            );
            assert_eq!(tpcds_query_order(INPUT.to_vec(), true, None, -seed), random);
        }
    }

    #[test]
    fn empty_and_singleton_orders_are_unchanged() {
        for (standard, seed) in [(false, None), (true, None), (true, Some(i64::MIN))] {
            assert!(tpcds_query_order(Vec::new(), standard, seed, i64::MIN).is_empty());
            assert_eq!(tpcds_query_order(vec![-1], standard, seed, i64::MIN), [-1]);
        }
    }

    #[test]
    fn signed_seeds_and_duplicate_items() {
        assert_eq!(
            tpcds_query_order(vec![9, 7, 7, 4], true, Some(i64::MIN), 0),
            [7, 4, 9, 7]
        );
        let original = tpcds_query_order(INPUT.to_vec(), false, None, i64::MIN);
        assert_eq!(
            tpcds_query_order(vec![97, 1, 14, 23, 1, 64, 6], false, None, -WIDE_SEED),
            [14, 6, 97, 23, 64, 1, 1]
        );
        assert_eq!(
            tpcds_query_order(INPUT.to_vec(), false, None, i64::MIN),
            original
        );
    }
}
