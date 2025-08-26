mod redis_types;
mod request;
mod resp_types;
mod response;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::SystemTime,
};

use anyhow::Result;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
};

use request::Request;
use response::Response;

use crate::{
    redis_types::RedisType,
    resp_types::{Array, BulkString, Integer, RespType},
};

fn process_request<'a>(
    request: Request<'a>,
    store: Arc<Mutex<HashMap<String, RedisType>>>,
    expire_store: Arc<Mutex<HashMap<String, SystemTime>>>,
) -> Response<'a> {
    match request {
        Request::Ping => Response::Pong,
        Request::Echo(echo) => Response::Echo(BulkString(Some(echo.to_string()))),
        Request::Set(key, value, expire) => {
            let mut unlocked_store = store.lock().unwrap();
            let mut unlocked_expire = expire_store.lock().unwrap();
            unlocked_store.insert(key.to_string(), RedisType::String(value.to_string()));
            if let Some(expire) = expire {
                unlocked_expire.insert(key.to_string(), expire);
            }
            Response::Set
        }
        Request::Get(key) => {
            let mut unlocked_expire = expire_store.lock().unwrap();
            let mut unlocked_store = store.lock().unwrap();
            match (unlocked_store.get(key), unlocked_expire.get(key)) {
                (Some(RedisType::String(value)), Some(expire)) if *expire > SystemTime::now() => {
                    Response::Get(Some(value.clone()))
                }
                (Some(_), Some(_)) => {
                    unlocked_store.remove(key);
                    unlocked_expire.remove(key);
                    Response::Get(None)
                }
                (Some(RedisType::String(value)), None) => Response::Get(Some(value.clone())),
                _ => Response::Get(None),
            }
        }
        Request::Rpush(key, values) => {
            let mut unlocked_store = store.lock().unwrap();
            if let Some(RedisType::List(list)) = unlocked_store.get_mut(key) {
                list.extend(values.iter().map(|x| x.to_string()));
                Response::Rpush(Integer(list.len() as i64))
            } else {
                let size = values.len() as i64;
                unlocked_store.insert(
                    key.to_string(),
                    RedisType::List(values.into_iter().map(String::from).collect()),
                );
                Response::Rpush(Integer(size))
            }
        }
        Request::Lpush(key, values) => {
            let mut unlocked_store = store.lock().unwrap();
            if let Some(RedisType::List(list)) = unlocked_store.get_mut(key) {
                for value in values {
                    list.push_front(value.to_string());
                }
                Response::Lpush(Integer(list.len() as i64))
            } else {
                let size = values.len() as i64;
                unlocked_store.insert(
                    key.to_string(),
                    RedisType::List(values.into_iter().rev().map(String::from).collect()),
                );
                Response::Lpush(Integer(size))
            }
        }
        Request::Lrange(key, start, end) => {
            let unlocked_store = store.lock().unwrap();
            if let Some(RedisType::List(list)) = unlocked_store.get(key) {
                if start >= list.len() as i64 {
                    Response::Lrange(Array(Some(Vec::new())))
                } else {
                    let start = if start >= 0 {
                        start
                    } else {
                        (list.len() as i64 + start).max(0)
                    } as usize;

                    let end = if end >= 0 {
                        end.min(list.len() as i64 - 1)
                    } else {
                        (list.len() as i64 + end).max(0)
                    } as usize;

                    if start > end {
                        Response::Lrange(Array(Some(Vec::new())))
                    } else {
                        Response::Lrange(Array(Some(
                            list.range(start..=end)
                                .map(|x| RespType::BulkString(BulkString(Some(x.clone()))))
                                .collect(),
                        )))
                    }
                }
            } else {
                Response::Lrange(Array(Some(Vec::new())))
            }
        }
        Request::Llen(key) => {
            let unlocked_store = store.lock().unwrap();
            if let Some(RedisType::List(list)) = unlocked_store.get(key) {
                Response::Llen(Integer(list.len() as i64))
            } else {
                Response::Llen(Integer(0))
            }
        }
        Request::Lpop(key, count) => {
            let mut unlocked_store = store.lock().unwrap();
            if let Some(RedisType::List(list)) = unlocked_store.get_mut(key) {
                if let Some(count) = count {
                    let mut result = Vec::new();
                    for _ in 0..count {
                        if let Some(value) = list.pop_front() {
                            result.push(RespType::BulkString(BulkString(Some(value.to_string()))));
                        } else {
                            break;
                        }
                    }
                    Response::Lpop(RespType::Array(Array(Some(result))))
                } else {
                    let result = list.pop_front();
                    Response::Lpop(RespType::BulkString(BulkString(result)))
                }
            } else {
                Response::Lpop(RespType::BulkString(BulkString(None)))
            }
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    store: Arc<Mutex<HashMap<String, RedisType>>>,
    expire_store: Arc<Mutex<HashMap<String, SystemTime>>>,
) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        let request = Request::parse(&buffer[..size])?;
        let response = process_request(request, Arc::clone(&store), Arc::clone(&expire_store));
        response.write_to(&mut socket).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    let store = Arc::new(Mutex::new(HashMap::new()));
    let expire_store = Arc::new(Mutex::new(HashMap::new()));

    loop {
        let (socket, _) = listener.accept().await?;
        let store = Arc::clone(&store);
        let expire_store = Arc::clone(&expire_store);
        tokio::spawn(async move {
            handle_connection(socket, store, expire_store)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
