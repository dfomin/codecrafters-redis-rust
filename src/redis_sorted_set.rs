use std::{cmp::Ordering, collections::BTreeSet};

#[derive(Debug, Copy, Clone, PartialEq)]
struct FloatKey(f64);

impl Eq for FloatKey {}

impl PartialOrd for FloatKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FloatKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}
pub struct RedisSortedSet {
    data: BTreeSet<(FloatKey, String)>,
}

impl RedisSortedSet {
    pub fn new() -> Self {
        Self {
            data: BTreeSet::new(),
        }
    }

    pub fn zadd(&mut self, score: f64, name: &str) -> i64 {
        self.data.insert((FloatKey(score), name.to_string()));
        1
    }
}
