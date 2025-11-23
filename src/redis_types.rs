use crate::{redis_list::RedisList, redis_string::RedisString};

#[derive(Clone)]
pub enum RedisType {
    String(RedisString),
    List(RedisList),
}
