use std::{collections::hash_map::Entry, time::SystemTime};

use crate::redis_types::{KVStoreData, RedisType};

fn set(entry: &mut Entry<String, String>, key: &str, value: &str, expire: Option<SystemTime>) {
    let data = KVStoreData {
        data: RedisType::String(value.to_string()),
        expire,
    };
    entry.and_modify(default).insert(key.to_string(), data);
}
