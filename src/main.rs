mod kvstore;
mod redis_types;
mod request;
mod resp_types;
mod response;
mod stream;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use anyhow::Result;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{
        mpsc,
        oneshot::{self, Sender},
        RwLock,
    },
    time,
};

use request::Request;
use response::Response;

use crate::{
    kvstore::KVStore,
    resp_types::{Array, BulkString, RespType, SimpleString},
    stream::{StreamEntry, StreamId, StreamIdState, StreamIdWrapper},
};

struct StreamWaiter {
    tx: Sender<Vec<(String, StreamId)>>,
    streams: Vec<(String, StreamId)>,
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
) -> (Vec<RespType>, bool) {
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

async fn process_request(
    request: Request,
    sender: oneshot::Sender<Response>,
    tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    store: Arc<RwLock<KVStore>>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
    stream_waiters: Arc<Mutex<Vec<StreamWaiter>>>,
) -> Response {
    match request {
        Request::Ping => {
            sender.send(Response::Pong);
            Response::Set
        }
        Request::Echo(echo) => {
            sender.send(Response::Echo(BulkString(Some(echo.to_string()))));
            Response::Set
        }
        Request::Set(_, _, _) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Get(_) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Rpush(_, _) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Lpush(_, _) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Lrange(_, _, _) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Llen(_) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Lpop(_, _) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Blpop(_, _) => {
            tx.send((request, sender)).await;
            Response::Set
        }
        Request::Type(key) => {
            let mut unlocked_store = store.write().await;
            let unlocked_stream_store = stream_store.lock().unwrap();
            if unlocked_store.get(&key).is_some() {
                Response::Type(SimpleString("string".to_string()))
            } else if unlocked_stream_store.get(&key).is_some() {
                Response::Type(SimpleString("stream".to_string()))
            } else {
                Response::Type(SimpleString("none".to_string()))
            }
        }
        Request::Xadd(key, id_state, values) => {
            let mut unlocked_stream_store = stream_store.lock().unwrap();
            let default_stream_id = StreamId::default();
            let stream = unlocked_stream_store.entry(key.to_string()).or_default();
            let id = match (id_state, stream.last()) {
                (StreamIdState::Complete(id), _) if id == default_stream_id => {
                    let message = "ERR The ID specified in XADD must be greater than 0-0";
                    return Response::Xadd(RespType::error(message.to_string()));
                }
                (StreamIdState::Complete(id), None) => id,
                (StreamIdState::Complete(id), Some(last)) => {
                    if last.id >= id {
                        let message = "ERR The ID specified in XADD is equal or smaller than the target stream top item";
                        return Response::Xadd(RespType::error(message.to_string()));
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
                        return Response::Xadd(RespType::error(message.to_string()));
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
            check_stream_waiters(&key, id, stream_waiters);
            Response::Xadd(RespType::bulk(id.to_string()))
        }
        Request::Xrange(key, start, end) => {
            let unlocked_stream_store = stream_store.lock().unwrap();
            if let Some(stream) = unlocked_stream_store.get(&key) {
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
    tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    store: Arc<RwLock<KVStore>>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
    stream_waiters: Arc<Mutex<Vec<StreamWaiter>>>,
) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        let (tx_client, rx_client) = oneshot::channel();
        let data = buffer[..size].to_vec();
        let request = Request::parse(&data)?;
        process_request(
            request,
            tx_client,
            tx.clone(),
            Arc::clone(&store),
            Arc::clone(&stream_store),
            Arc::clone(&stream_waiters),
        )
        .await;
        let response = rx_client.await?;
        response.write_to(&mut socket).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    let mut store = KVStore::new();
    let deprecated_store = Arc::new(RwLock::new(KVStore::new()));
    let stream_store = Arc::new(Mutex::new(HashMap::new()));
    let stream_waiters = Arc::new(Mutex::new(Vec::new()));

    let tx = store.tx.clone();
    tokio::spawn(async move {
        store.process().await;
    });

    loop {
        let (socket, _) = listener.accept().await?;
        let tx = tx.clone();
        let deprecated_store = Arc::clone(&deprecated_store);
        let stream_store = Arc::clone(&stream_store);
        let stream_waiters = Arc::clone(&stream_waiters);
        tokio::spawn(async move {
            handle_connection(socket, tx, deprecated_store, stream_store, stream_waiters)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
