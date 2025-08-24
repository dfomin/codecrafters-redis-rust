use anyhow::{Error, Result};
use bytes::BytesMut;
use tokio::{io::AsyncWriteExt, net::TcpStream};

use crate::redis_types::{BulkString, RedisType, SimpleString};

pub enum Response<'a> {
    Pong,
    Echo(BulkString<'a>),
    Set,
    Get(Option<String>),
}

impl<'a> Response<'a> {
    pub async fn write_to(self, socket: &mut TcpStream) -> Result<()> {
        let mut buf = BytesMut::new();
        match self {
            Self::Pong => RedisType::SimpleString(SimpleString("PONG")).write_bytes(&mut buf),
            Self::Echo(echo) => {
                RedisType::BulkString(echo).write_bytes(&mut buf);
            }
            Self::Set => RedisType::SimpleString(SimpleString("OK")).write_bytes(&mut buf),
            Self::Get(value) => {
                RedisType::BulkString(BulkString(value.as_deref())).write_bytes(&mut buf);
            }
        }
        socket.write_all(&buf).await.map_err(Error::from)
    }
}
