use std::time::{Duration, SystemTime};

use anyhow::{anyhow, Error, Result};

use crate::{
    resp_types::parse_array,
    stream::{StreamId, StreamIdState},
};

pub enum Request<'a> {
    Ping,
    Echo(&'a str),
    Set(&'a str, &'a str, Option<SystemTime>),
    Get(&'a str),
    Rpush(&'a str, Vec<&'a str>),
    Lpush(&'a str, Vec<&'a str>),
    Lrange(&'a str, i64, i64),
    Llen(&'a str),
    Lpop(&'a str, Option<i64>),
    Blpop(&'a str, Option<f64>),
    Type(&'a str),
    Xadd(&'a str, StreamIdState, Vec<(&'a str, &'a str)>),
    Xrange(&'a str, Option<StreamId>, Option<StreamId>),
    Xread(Vec<(String, StreamId)>, Option<u64>),
}

impl<'a> Request<'a> {
    pub fn parse(data: &'a [u8]) -> Result<Request<'a>> {
        let mut index = 0;
        while index < data.len() {
            if data[index] == b'*' {
                let (array, new_index) = parse_array(data, index + 1)?;
                index = new_index;
                if array.len() == 1 && array[0].to_lowercase() == "ping" && index == data.len() {
                    return Ok(Request::Ping);
                } else if array.len() == 2
                    && array[0].to_lowercase() == "echo"
                    && index == data.len()
                {
                    return Ok(Request::Echo(array[1]));
                } else if array.len() == 3 && array[0].to_lowercase() == "set" {
                    return Ok(Request::Set(array[1], array[2], None));
                } else if array.len() == 5
                    && array[0].to_lowercase() == "set"
                    && array[3].to_lowercase() == "px"
                {
                    let ttl = array[4].parse()?;
                    let expire = SystemTime::now() + Duration::from_millis(ttl);
                    return Ok(Request::Set(array[1], array[2], Some(expire)));
                } else if array.len() == 2 && array[0].to_lowercase() == "get" {
                    return Ok(Request::Get(array[1]));
                } else if array.len() > 2 && array[0].to_lowercase() == "rpush" {
                    return Ok(Request::Rpush(array[1], array[2..].to_vec()));
                } else if array.len() > 2 && array[0].to_lowercase() == "lpush" {
                    return Ok(Request::Lpush(array[1], array[2..].to_vec()));
                } else if array.len() == 4 && array[0].to_lowercase() == "lrange" {
                    let key = array[1];
                    let start = array[2].parse()?;
                    let end = array[3].parse()?;
                    return Ok(Request::Lrange(key, start, end));
                } else if array.len() == 2 && array[0].to_lowercase() == "llen" {
                    return Ok(Request::Llen(array[1]));
                } else if array.len() > 1 && array[0].to_lowercase() == "lpop" {
                    let count = if array.len() == 3 {
                        Some(array[2].parse()?)
                    } else {
                        None
                    };
                    return Ok(Request::Lpop(array[1], count));
                } else if array.len() == 3 && array[0].to_lowercase() == "blpop" {
                    let timeout = if array[2] == "0" {
                        None
                    } else {
                        Some(array[2].parse()?)
                    };
                    return Ok(Request::Blpop(array[1], timeout));
                } else if array.len() == 2 && array[0].to_lowercase() == "type" {
                    return Ok(Request::Type(array[1]));
                } else if array.len() > 4
                    && array[0].to_lowercase() == "xadd"
                    && array.len() % 2 == 1
                {
                    let id = StreamIdState::parse(array[2]).ok_or_else(|| anyhow!("Wrong id"))?;
                    let pairs = array[3..]
                        .windows(2)
                        .map(|slice| (slice[0], slice[1]))
                        .collect();
                    return Ok(Request::Xadd(array[1], id, pairs));
                } else if array.len() == 4 && array[0].to_lowercase() == "xrange" {
                    let start = if array[2] == "-" {
                        None
                    } else {
                        if let Some(StreamIdState::Complete(start_index)) =
                            StreamIdState::parse(array[2])
                        {
                            Some(start_index)
                        } else {
                            return Err(Error::msg("Wrong indices"));
                        }
                    };
                    let end = if array[3] == "+" {
                        None
                    } else {
                        if let Some(StreamIdState::Complete(end_index)) =
                            StreamIdState::parse(array[3])
                        {
                            Some(end_index)
                        } else {
                            return Err(Error::msg("Wrong indices"));
                        }
                    };
                    return Ok(Request::Xrange(array[1], start, end));
                } else if array.len() >= 4
                    && array.len() % 2 == 0
                    && array[0].to_lowercase() == "xread"
                    && array[1].to_lowercase() == "streams"
                {
                    let shift = (array.len() - 2) / 2;
                    let mut pairs = Vec::new();
                    for i in 0..shift {
                        if let Some(StreamIdState::Complete(stream_id)) =
                            StreamIdState::parse(array[2 + i + shift])
                        {
                            pairs.push((array[2 + i].to_string(), stream_id));
                        } else {
                            let payload = std::str::from_utf8(&data)?;
                            return Err(Error::msg(format!("Unexpected input '{}'", payload)));
                        }
                    }
                    return Ok(Request::Xread(pairs, None));
                } else if array.len() >= 4
                    && array.len() % 2 == 0
                    && array[0].to_lowercase() == "xread"
                    && array[1].to_lowercase() == "block"
                    && array[3].to_lowercase() == "streams"
                {
                    let timeout = array[2].parse()?;
                    let shift = (array.len() - 4) / 2;
                    let mut pairs = Vec::new();
                    for i in 0..shift {
                        if let Some(StreamIdState::Complete(stream_id)) =
                            StreamIdState::parse(array[4 + i + shift])
                        {
                            pairs.push((array[4 + i].to_string(), stream_id));
                        } else {
                            let payload = std::str::from_utf8(&data)?;
                            return Err(Error::msg(format!("Unexpected input '{}'", payload)));
                        }
                    }
                    return Ok(Request::Xread(pairs, Some(timeout)));
                } else {
                    let payload = std::str::from_utf8(&data)?;
                    return Err(Error::msg(format!("Unexpected input '{}'", payload)));
                }
            } else {
                let payload = std::str::from_utf8(&data)?;
                return Err(Error::msg(format!("Unexpected input '{}'", payload)));
            }
        }
        let payload = std::str::from_utf8(&data)?;
        Err(Error::msg(format!("Unexpected input '{}'", payload)))
    }
}
