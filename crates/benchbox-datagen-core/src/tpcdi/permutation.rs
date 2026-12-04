//! PDGF's `BijectivePermutation`: the affine permutation `x -> (b * x + c) mod p` of
//! `0..p`, with `b` coprime to `p`, drawn from a random stream at construction.
//!
//! PDGF picks one of several implementations by size; all compute the same mapping where
//! they apply, so one exact implementation covers them. Tables of at most two rows use a
//! degenerate permutation.

use super::rng::PdgfDefaultRandom;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Permutation {
    /// `max <= 2`: 0 stays 0, anything else maps to 1.
    Degenerate {
        max: i64,
    },
    Affine {
        p: i64,
        b: i64,
        b_inv: i64,
        c: i64,
    },
}

impl Permutation {
    /// `BijectivePermutation.newInstance(max, rng)`. The draw order is fixed: candidates
    /// for `b` first (each one `nextDouble`, at most 1001), then one for `c`.
    pub(super) fn new(max: i64, rng: &mut PdgfDefaultRandom) -> Result<Self, String> {
        if max <= 2 {
            return Ok(Self::Degenerate { max });
        }
        let limit_b = max.min(i64::from(i32::MAX));
        let even = max & 1 == 0;
        let mut tries = 0;
        let (b, b_inv) = loop {
            let mut candidate = (rng.next_double() * limit_b as f64) as i64;
            if even && candidate & 1 == 0 {
                candidate += 1;
            }
            if gcd(candidate, max) == 1
                && let Some(inverse) = mod_inverse(candidate, max)
            {
                break (candidate, inverse);
            }
            let exhausted = tries >= 1000;
            tries += 1;
            if exhausted {
                return Err(format!(
                    "no multiplicative inverse found for permutation of {max}"
                ));
            }
        };
        let limit_c = (i64::MAX - max).min(max.min(i64::from(i32::MAX)));
        let c = (rng.next_double() * limit_c as f64) as i64;
        if c < 0 {
            return Err(format!("permutation offset {c} out of bounds"));
        }
        Ok(Self::Affine {
            p: max,
            b,
            b_inv,
            c,
        })
    }

    pub(super) fn permutation(&self, x: i64) -> i64 {
        match *self {
            Self::Degenerate { .. } => i64::from(x != 0),
            Self::Affine { p, b, c, .. } => affine(x, b, c, p),
        }
    }

    /// The size of the permuted range.
    pub(super) fn max(&self) -> i64 {
        match *self {
            Self::Degenerate { max } => max,
            Self::Affine { p, .. } => p,
        }
    }

    pub(super) fn inverse(&self, y: i64) -> i64 {
        match *self {
            Self::Degenerate { .. } => i64::from(y != 0),
            Self::Affine { p, b_inv, c, .. } => affine(y - c, b_inv, 0, p),
        }
    }
}

/// `(x * b + c) mod p` in the non-negative range, exact: in 64 bits when the product fits
/// (always for the sizes of the TPC-DI tables), in 128 bits otherwise. That agrees with every
/// PDGF variant where it applies.
fn affine(x: i64, b: i64, c: i64, p: i64) -> i64 {
    match x.checked_mul(b).and_then(|v| v.checked_add(c)) {
        Some(v) => v.rem_euclid(p),
        None => (i128::from(x) * i128::from(b) + i128::from(c)).rem_euclid(i128::from(p)) as i64,
    }
}

fn gcd(mut a: i64, mut b: i64) -> i64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a.abs()
}

/// `b^-1 mod p` when it exists, in `1..p`.
fn mod_inverse(b: i64, p: i64) -> Option<i64> {
    let (mut old_r, mut r) = (i128::from(b), i128::from(p));
    let (mut old_s, mut s) = (1i128, 0i128);
    while r != 0 {
        let q = old_r / r;
        (old_r, r) = (r, old_r - q * r);
        (old_s, s) = (s, old_s - q * s);
    }
    (old_r == 1).then(|| old_s.rem_euclid(i128::from(p)) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn affine_permutation_is_a_bijection_with_a_working_inverse() {
        for max in [3, 10, 15_000, 4_096, 25_001] {
            let mut rng = PdgfDefaultRandom::new(987_654_321);
            let perm = Permutation::new(max, &mut rng).unwrap();
            let mut seen = vec![false; max as usize];
            for x in 0..max {
                let y = perm.permutation(x);
                assert!((0..max).contains(&y));
                assert!(!seen[y as usize], "collision at {x}");
                seen[y as usize] = true;
                assert_eq!(perm.inverse(y), x);
            }
        }
    }

    #[test]
    fn affine_arithmetic_is_exact_when_the_product_overflows_64_bits() {
        let p = (1i64 << 62) + 135;
        let b = i64::from(i32::MAX);
        let c = 1_234_567_890;
        let perm = Permutation::Affine {
            p,
            b,
            b_inv: mod_inverse(b, p).unwrap(),
            c,
        };
        for x in [0, 1, 12_345, p / 3, p - 2, p - 1] {
            let expected =
                (i128::from(x) * i128::from(b) + i128::from(c)).rem_euclid(i128::from(p));
            assert_eq!(i128::from(perm.permutation(x)), expected, "x {x}");
            assert_eq!(perm.inverse(perm.permutation(x)), x, "x {x}");
        }
    }

    #[test]
    fn tiny_tables_are_degenerate() {
        let mut rng = PdgfDefaultRandom::new(1);
        let perm = Permutation::new(2, &mut rng).unwrap();
        assert_eq!(perm, Permutation::Degenerate { max: 2 });
        assert_eq!((perm.permutation(0), perm.permutation(1)), (0, 1));
    }
}
