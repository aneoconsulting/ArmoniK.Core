// This file is part of the ArmoniK project. Copyright (C) ANEO, 2021-2026.
// SPDX-License-Identifier: AGPL-3.0-or-later

//! Millisecond grid defined in “Lease histograms in `/stats`” in `docs/protocol.md`.

use serde::{Serialize, Serializer};

// Durations are whole milliseconds, so flooring the inclusive upper bounds
// preserves every comparison. The last bucket has no upper bound.
const BOUNDS: [u64; 63] = {
    const R: f64 = 1.259921049894873;
    let factors = [1.0, R, R * R];
    let mut bounds = [0; 63];
    let mut i = 0;
    while i < bounds.len() {
        bounds[i] = ((10u64 << (i / 3)) as f64 * factors[i % 3]) as u64;
        i += 1;
    }
    bounds
};

fn bucket(ms: u64) -> usize {
    if ms <= BOUNDS[0] {
        return 0;
    }
    BOUNDS.partition_point(|&upper| upper < ms)
}

/// 64 bucket counts for cumulative lease durations or a snapshot of current ages.
#[derive(Clone, Debug)]
pub struct Histogram(pub [u64; 64]);

impl Histogram {
    /// Count one observation in the bucket containing `ms`.
    pub fn record(&mut self, ms: u64) {
        self.0[bucket(ms)] += 1;
    }
}

impl Default for Histogram {
    fn default() -> Self {
        Self([0; 64])
    }
}

impl Serialize for Histogram {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.as_slice().serialize(serializer)
    }
}

/// Cumulative lease duration histograms by outcome since partition creation.
#[derive(Clone, Debug, Default, Serialize)]
pub struct LeaseEnds {
    pub ack: Histogram,
    pub nack: Histogram,
    pub expired: Histogram,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inclusive_millisecond_bounds_and_open_tail() {
        assert_eq!(bucket(0), 0);
        for (i, upper) in [(0, 10), (1, 12), (3, 20), (30, 10_240), (62, 16_645_106)] {
            assert_eq!(BOUNDS[i], upper);
        }
        for (i, &upper) in BOUNDS.iter().enumerate() {
            assert_eq!(bucket(upper), i);
            assert_eq!(bucket(upper + 1), i + 1);
        }
        assert_eq!(bucket(u64::MAX), 63);
    }
}
