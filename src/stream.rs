use std::fmt;

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Clone, Copy, Default)]
pub struct StreamId {
    milliseconds_time: u64,
    sequence_number: u64,
}

impl StreamId {
    pub fn parse(s: &str) -> Option<Self> {
        let (first, second) = s.split_once("-")?;
        let milliseconds_time = first.parse().ok()?;
        let sequence_number = second.parse().ok()?;
        Some(Self {
            milliseconds_time,
            sequence_number,
        })
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.milliseconds_time, self.sequence_number)
    }
}

pub struct StreamEntry {
    pub id: StreamId,
    pub values: Vec<(String, String)>,
}
