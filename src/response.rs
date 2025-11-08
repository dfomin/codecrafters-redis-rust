use anyhow::{Error, Result};
use bytes::BytesMut;
use tokio::{io::AsyncWriteExt, net::TcpStream};

use crate::resp_types::{Array, BulkString, Integer, RespType, SimpleError, SimpleString};

pub enum Response {
    Pong,
    Echo(BulkString),
    Set,
    Get(BulkString),
    Rpush(Integer),
    Lpush(Integer),
    Lrange(Array),
    Llen(Integer),
    Lpop(RespType),
    Blpop(RespType),
    Type(SimpleString),
    Xadd(RespType),
    Xrange(Array),
    Xread(Array),
    Incr(RespType),
    Multi(SimpleString),
    Exec(SimpleError),
}

impl Response {
    pub async fn write_to(self, socket: &mut TcpStream) -> Result<()> {
        let mut buf = BytesMut::new();
        match self {
            Self::Pong => RespType::simple("PONG".to_string()).write_bytes(&mut buf),
            Self::Echo(echo) => RespType::BulkString(echo).write_bytes(&mut buf),
            Self::Set => RespType::simple("OK".to_string()).write_bytes(&mut buf),
            Self::Get(value) => RespType::BulkString(value).write_bytes(&mut buf),
            Self::Rpush(value) => RespType::Integer(value).write_bytes(&mut buf),
            Self::Lpush(value) => RespType::Integer(value).write_bytes(&mut buf),
            Self::Lrange(values) => RespType::Array(values).write_bytes(&mut buf),
            Self::Llen(value) => RespType::Integer(value).write_bytes(&mut buf),
            Self::Lpop(value @ RespType::BulkString(_)) => value.write_bytes(&mut buf),
            Self::Lpop(value @ RespType::Array(_)) => value.write_bytes(&mut buf),
            Self::Lpop(_) => panic!("Unexpected LPOP value"),
            Self::Blpop(value @ RespType::BulkString(_)) => value.write_bytes(&mut buf),
            Self::Blpop(value @ RespType::Array(_)) => value.write_bytes(&mut buf),
            Self::Blpop(_) => panic!("Unexpected BLPOP value"),
            Self::Type(value) => RespType::SimpleString(value).write_bytes(&mut buf),
            Self::Xadd(value @ RespType::BulkString(_)) => value.write_bytes(&mut buf),
            Self::Xadd(value @ RespType::SimpleError(_)) => value.write_bytes(&mut buf),
            Self::Xadd(_) => panic!("Unexpected XADD value"),
            Self::Xrange(value) => RespType::Array(value).write_bytes(&mut buf),
            Self::Xread(value) => RespType::Array(value).write_bytes(&mut buf),
            Self::Incr(value) => value.write_bytes(&mut buf),
            Self::Multi(value) => RespType::SimpleString(value).write_bytes(&mut buf),
            Self::Exec(value) => RespType::SimpleError(value).write_bytes(&mut buf),
        }
        socket.write_all(&buf).await.map_err(Error::from)
    }
}
