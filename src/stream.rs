use std::fmt;

pub enum StreamIdState {
    WildCard,
    OnlySequence(u64),
    Complete(StreamId),
}

impl StreamIdState {
    pub fn parse(s: &str) -> Option<Self> {
        if s == "*" {
            return Some(Self::WildCard);
        }
        let (first, second) = s.split_once("-")?;
        let milliseconds_time = first.parse().ok()?;
        if second == "*" {
            return Some(Self::OnlySequence(milliseconds_time));
        }
        let sequence_number = second.parse().ok()?;
        Some(Self::Complete(StreamId {
            milliseconds_time,
            sequence_number,
        }))
    }
}

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd, Clone, Copy, Default)]
pub struct StreamId {
    pub milliseconds_time: u64,
    pub sequence_number: u64,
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
