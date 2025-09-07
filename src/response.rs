use anyhow::{Error, Result};
use bytes::BytesMut;
use tokio::{io::AsyncWriteExt, net::TcpStream};

use crate::resp_types::{Array, BulkString, Integer, RespType, SimpleString};

pub enum Response<'a> {
    Pong,
    Echo(BulkString),
    Set,
    Get(Option<String>),
    Rpush(Integer),
    Lpush(Integer),
    Lrange(Array<'a>),
    Llen(Integer),
    Lpop(RespType<'a>),
    Blpop(RespType<'a>),
    Type(SimpleString<'a>),
    Xadd(RespType<'a>),
    Xrange(Array<'a>),
    Xread(Array<'a>),
}

impl<'a> Response<'a> {
    pub async fn write_to(self, socket: &mut TcpStream) -> Result<()> {
        let mut buf = BytesMut::new();
        match self {
            Self::Pong => RespType::SimpleString(SimpleString("PONG")).write_bytes(&mut buf),
            Self::Echo(echo) => RespType::BulkString(echo).write_bytes(&mut buf),
            Self::Set => RespType::SimpleString(SimpleString("OK")).write_bytes(&mut buf),
            Self::Get(value) => RespType::BulkString(BulkString(value)).write_bytes(&mut buf),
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
        }
        socket.write_all(&buf).await.map_err(Error::from)
    }
}
