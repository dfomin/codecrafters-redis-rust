mod redis_types;
mod request;
mod resp_types;
mod response;
mod stream;

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use anyhow::Result;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::oneshot::{self, Sender},
    time,
};

use request::Request;
use response::Response;

use crate::{
    redis_types::RedisType,
    resp_types::{Array, BulkString, Integer, RespType, SimpleString},
    stream::{StreamEntry, StreamId, StreamIdState, StreamIdWrapper},
};

struct Client {
    tx: Sender<String>,
}

struct StreamWaiter {
    tx: Sender<Vec<(String, StreamId)>>,
    streams: Vec<(String, StreamId)>,
}

fn check_blocking_customers(
    key: &str,
    value: &str,
    blpop_queue: Arc<Mutex<HashMap<String, VecDeque<Client>>>>,
) -> bool {
    while let Some(queue) = blpop_queue.lock().unwrap().get_mut(key) {
        if let Some(client) = queue.pop_front() {
            if client.tx.send(value.to_string()).is_ok() {
                return true;
            }
        } else {
            break;
        }
    }
    false
}

fn check_stream_waiters(
    key: &str,
    stream_id: StreamId,
    stream_waiters: Arc<Mutex<Vec<StreamWaiter>>>,
) {
    let mut new_waiters = Vec::new();
    let mut unlocked_waiters = stream_waiters.lock().unwrap();
    for waiter in unlocked_waiters.drain(..) {
        let mut found = false;
        for pair in waiter.streams.iter() {
            if pair.0 == key && pair.1 < stream_id {
                found = true;
                break;
            }
        }
        if found {
            waiter.tx.send(waiter.streams.clone()).unwrap();
        } else {
            new_waiters.push(waiter);
        }
    }
    *unlocked_waiters = new_waiters;
}

fn parse_xread(
    pairs: &Vec<(String, StreamIdWrapper)>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
) -> Vec<(String, StreamId)> {
    let mut parsed_pairs = Vec::new();
    let unlocked_stream_store = stream_store.lock().unwrap();
    for pair in pairs {
        let key = &pair.0;
        let start = pair.1;
        if let Some(stream) = unlocked_stream_store.get(key) {
            let start_id = if let StreamIdWrapper::Defined(start_id) = start {
                start_id
            } else {
                if let Some(last) = stream.last() {
                    last.id
                } else {
                    StreamId::default()
                }
            };
            parsed_pairs.push((key.clone(), start_id));
        }
    }
    parsed_pairs
}

fn xread<'a>(
    pairs: &Vec<(String, StreamId)>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
) -> (Vec<RespType<'a>>, bool) {
    let unlocked_stream_store = stream_store.lock().unwrap();
    let mut result: Vec<RespType> = Vec::new();
    let mut non_empty = false;
    for pair in pairs {
        let key = &pair.0;
        let start = pair.1;
        let mut stream_result = Vec::new();
        stream_result.push(RespType::bulk(key.to_string()));
        if let Some(stream) = unlocked_stream_store.get(key) {
            for i in 0..stream.len() {
                if stream[i].id > start {
                    let mut elements = Vec::new();
                    elements.push(RespType::bulk(stream[i].id.to_string()));
                    let mut values = Vec::new();
                    for value in &stream[i].values {
                        values.push(RespType::bulk(value.0.to_string()));
                        values.push(RespType::bulk(value.1.to_string()));
                    }
                    elements.push(RespType::array(values));
                    let elements_array = RespType::array(elements);
                    stream_result.push(RespType::array(vec![elements_array]));
                    non_empty = true;
                }
            }
        }
        result.push(RespType::array(stream_result));
    }
    (result, non_empty)
}

async fn process_request<'a>(
    request: Request<'a>,
    store: Arc<Mutex<HashMap<String, RedisType>>>,
    expire_store: Arc<Mutex<HashMap<String, SystemTime>>>,
    blpop_queue: Arc<Mutex<HashMap<String, VecDeque<Client>>>>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
    stream_waiters: Arc<Mutex<Vec<StreamWaiter>>>,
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
            let mut unlocked_store = store.lock().unwrap();
            let mut unlocked_expire = expire_store.lock().unwrap();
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
                let result = list.len() + values.len();
                for value in values {
                    if !check_blocking_customers(key, value, Arc::clone(&blpop_queue)) {
                        list.push_back(value.to_string());
                    }
                }
                Response::Rpush(Integer(result as i64))
            } else {
                let size = values.len() as i64;
                let mut list = VecDeque::new();
                for value in values.into_iter() {
                    if !check_blocking_customers(key, value, Arc::clone(&blpop_queue)) {
                        list.push_back(value.to_string());
                    }
                }
                unlocked_store.insert(key.to_string(), RedisType::List(list));
                Response::Rpush(Integer(size))
            }
        }
        Request::Lpush(key, values) => {
            let mut unlocked_store = store.lock().unwrap();
            if let Some(RedisType::List(list)) = unlocked_store.get_mut(key) {
                let result = list.len() + values.len();
                for value in values {
                    if !check_blocking_customers(key, value, Arc::clone(&blpop_queue)) {
                        list.push_front(value.to_string());
                    }
                }
                Response::Lpush(Integer(result as i64))
            } else {
                let size = values.len() as i64;
                let mut list = VecDeque::new();
                for value in values.into_iter() {
                    if !check_blocking_customers(key, value, Arc::clone(&blpop_queue)) {
                        list.push_front(value.to_string());
                    }
                }
                unlocked_store.insert(key.to_string(), RedisType::List(list));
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
                                .map(|x| RespType::bulk(x.clone()))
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
                            result.push(RespType::bulk(value.to_string()));
                        } else {
                            break;
                        }
                    }
                    Response::Lpop(RespType::array(result))
                } else {
                    let result = list.pop_front();
                    Response::Lpop(RespType::BulkString(BulkString(result)))
                }
            } else {
                Response::Lpop(RespType::bulk_none())
            }
        }
        Request::Blpop(key, timeout) => {
            {
                let mut unlocked_store = store.lock().unwrap();
                if let Some(RedisType::List(list)) = unlocked_store.get_mut(key) {
                    if let Some(element) = list.pop_front() {
                        return Response::Blpop(RespType::array(vec![
                            RespType::bulk(key.to_string()),
                            RespType::bulk(element),
                        ]));
                    }
                }
            }
            let (tx, rx) = oneshot::channel();
            {
                let mut unlocked_blpop_queue = blpop_queue.lock().unwrap();
                unlocked_blpop_queue
                    .entry(key.to_string())
                    .or_default()
                    .push_back(Client { tx: tx });
            }
            if let Some(timeout) = timeout {
                match time::timeout(Duration::from_millis((timeout * 1000.0) as u64), rx).await {
                    Ok(Ok(element)) => {
                        let bulk_key = RespType::bulk(key.to_string());
                        let bulk_value = RespType::bulk(element);
                        Response::Blpop(RespType::array(vec![bulk_key, bulk_value]))
                    }
                    _ => Response::Blpop(RespType::Array(Array(None))),
                }
            } else {
                let element = rx.await.unwrap();
                Response::Blpop(RespType::array(vec![
                    RespType::bulk(key.to_string()),
                    RespType::bulk(element),
                ]))
            }
        }
        Request::Type(key) => {
            let unlocked_store = store.lock().unwrap();
            let unlocked_stream_store = stream_store.lock().unwrap();
            if unlocked_store.get(key).is_some() {
                Response::Type(SimpleString("string"))
            } else if unlocked_stream_store.get(key).is_some() {
                Response::Type(SimpleString("stream"))
            } else {
                Response::Type(SimpleString("none"))
            }
        }
        Request::Xadd(key, id_state, values) => {
            let mut unlocked_stream_store = stream_store.lock().unwrap();
            let default_stream_id = StreamId::default();
            let stream = unlocked_stream_store.entry(key.to_string()).or_default();
            let id = match (id_state, stream.last()) {
                (StreamIdState::Complete(id), _) if id == default_stream_id => {
                    let message = "ERR The ID specified in XADD must be greater than 0-0";
                    return Response::Xadd(RespType::error(message));
                }
                (StreamIdState::Complete(id), None) => id,
                (StreamIdState::Complete(id), Some(last)) => {
                    if last.id >= id {
                        let message = "ERR The ID specified in XADD is equal or smaller than the target stream top item";
                        return Response::Xadd(RespType::error(message));
                    }
                    id
                }
                (StreamIdState::OnlySequence(milliseconds_time), None) => StreamId {
                    milliseconds_time,
                    sequence_number: if milliseconds_time == 0 { 1 } else { 0 },
                },
                (StreamIdState::OnlySequence(milliseconds_time), Some(last)) => {
                    if last.id.milliseconds_time > milliseconds_time {
                        let message = "ERR The ID specified in XADD is equal or smaller than the target stream top item";
                        return Response::Xadd(RespType::error(message));
                    } else if last.id.milliseconds_time == milliseconds_time {
                        StreamId {
                            milliseconds_time,
                            sequence_number: last.id.sequence_number + 1,
                        }
                    } else {
                        StreamId {
                            milliseconds_time,
                            sequence_number: 0,
                        }
                    }
                }
                (StreamIdState::WildCard, None) => StreamId {
                    milliseconds_time: SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64,
                    sequence_number: 0,
                },
                (StreamIdState::WildCard, Some(last)) => {
                    let current_time = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64;
                    let milliseconds_time = current_time.max(last.id.milliseconds_time);
                    StreamId {
                        milliseconds_time: milliseconds_time,
                        sequence_number: if last.id.milliseconds_time == milliseconds_time {
                            last.id.sequence_number + 1
                        } else {
                            0
                        },
                    }
                }
            };
            stream.push(StreamEntry {
                id,
                values: values
                    .into_iter()
                    .map(|pair| (pair.0.to_string(), pair.1.to_string()))
                    .collect(),
            });
            check_stream_waiters(key, id, stream_waiters);
            Response::Xadd(RespType::bulk(id.to_string()))
        }
        Request::Xrange(key, start, end) => {
            let unlocked_stream_store = stream_store.lock().unwrap();
            if let Some(stream) = unlocked_stream_store.get(key) {
                let mut start_index: Option<usize> = None;
                let mut end_index: Option<usize> = None;
                for i in 0..stream.len() {
                    if start_index.is_none() && stream[i].id >= start.unwrap_or_default() {
                        start_index = Some(i);
                    }
                    if let Some(end) = end {
                        if stream[i].id > end {
                            end_index = Some(i);
                            break;
                        }
                    }
                }
                match (start_index, end_index) {
                    (None, None) => Response::Xrange(Array(Some(Vec::new()))),
                    (Some(start_index), None) => Response::Xrange(Array(Some(
                        stream[start_index..].into_iter().map(Into::into).collect(),
                    ))),
                    (None, Some(end_index)) => Response::Xrange(Array(Some(
                        stream[..end_index].into_iter().map(Into::into).collect(),
                    ))),
                    (Some(start_index), Some(end_index)) => Response::Xrange(Array(Some(
                        stream[start_index..end_index]
                            .into_iter()
                            .map(Into::into)
                            .collect(),
                    ))),
                }
            } else {
                Response::Xrange(Array(Some(Vec::new())))
            }
        }
        Request::Xread(pairs, timeout) => {
            let parsed_pairs = parse_xread(&pairs, Arc::clone(&stream_store));
            let (result, non_empty) = xread(&parsed_pairs, Arc::clone(&stream_store));
            if non_empty {
                return Response::Xread(Array(Some(result)));
            }
            let Some(timeout) = timeout else {
                return Response::Xread(Array(Some(Vec::new())));
            };
            let (tx, rx) = oneshot::channel();
            {
                let mut unlocked_waiters = stream_waiters.lock().unwrap();
                unlocked_waiters.push(StreamWaiter {
                    tx: tx,
                    streams: parsed_pairs.clone(),
                });
            }
            if timeout > 0 {
                match time::timeout(Duration::from_millis(timeout), rx).await {
                    Ok(Ok(pairs)) => {
                        let (result, _) = xread(&pairs, stream_store);
                        Response::Xread(Array(Some(result)))
                    }
                    _ => Response::Xread(Array(None)),
                }
            } else {
                let pairs = rx.await.unwrap();
                let (result, _) = xread(&pairs, stream_store);
                Response::Xread(Array(Some(result)))
            }
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    store: Arc<Mutex<HashMap<String, RedisType>>>,
    expire_store: Arc<Mutex<HashMap<String, SystemTime>>>,
    blpop_queue: Arc<Mutex<HashMap<String, VecDeque<Client>>>>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
    stream_waiters: Arc<Mutex<Vec<StreamWaiter>>>,
) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        let request = Request::parse(&buffer[..size])?;
        let response = process_request(
            request,
            Arc::clone(&store),
            Arc::clone(&expire_store),
            Arc::clone(&blpop_queue),
            Arc::clone(&stream_store),
            Arc::clone(&stream_waiters),
        );
        response.await.write_to(&mut socket).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    let store = Arc::new(Mutex::new(HashMap::new()));
    let expire_store = Arc::new(Mutex::new(HashMap::new()));
    let blpop_queue = Arc::new(Mutex::new(HashMap::new()));
    let stream_store = Arc::new(Mutex::new(HashMap::new()));
    let stream_waiters = Arc::new(Mutex::new(Vec::new()));

    loop {
        let (socket, _) = listener.accept().await?;
        let store = Arc::clone(&store);
        let expire_store = Arc::clone(&expire_store);
        let blpop_queue = Arc::clone(&blpop_queue);
        let stream_store = Arc::clone(&stream_store);
        let stream_waiters = Arc::clone(&stream_waiters);
        tokio::spawn(async move {
            handle_connection(
                socket,
                store,
                expire_store,
                blpop_queue,
                stream_store,
                stream_waiters,
            )
            .await
            .expect("Connection is handled correctly");
        });
    }
}
