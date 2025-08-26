use std::collections::VecDeque;

pub enum RedisType {
    String(String),
    List(VecDeque<String>),
}
