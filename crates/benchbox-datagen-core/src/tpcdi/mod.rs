//! TPC-DI data generation, byte-identical to DIGen 1.1.0 (PDGF v2.5).
//!
//! This is the milestone-0 scaffold: the random-number and seeding primitives that every
//! generator builds on. Nothing here is wired to the public API or the Python package yet;
//! generators arrive in later milestones, so the dead-code allowance below is temporary.
#![allow(dead_code)]

pub(crate) mod rng;
