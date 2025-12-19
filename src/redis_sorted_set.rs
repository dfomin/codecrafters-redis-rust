use std::{
    cmp::Ordering,
    collections::{BTreeSet, HashMap},
};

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
    keys: HashMap<String, FloatKey>,
    data: BTreeSet<(FloatKey, String)>,
}

impl RedisSortedSet {
    pub fn new() -> Self {
        Self {
            keys: HashMap::new(),
            data: BTreeSet::new(),
        }
    }

    pub fn zadd(&mut self, score: f64, name: &str) -> i64 {
        let mut result = 1;
        if let Some(&old_score) = self.keys.get(name) {
            result -= 1;
            self.data.remove(&(old_score, name.to_string()));
        }
        self.keys.insert(name.to_string(), FloatKey(score));
        self.data.insert((FloatKey(score), name.to_string()));
        result
    }

    pub fn zrank(&self, name: &str) -> Option<i64> {
        self.data
            .iter()
            .enumerate()
            .find(|(_, (_, v))| v == name)
            .map(|(i, _)| i as i64)
    }
}
