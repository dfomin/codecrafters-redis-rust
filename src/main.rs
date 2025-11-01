mod kvstore;
mod redis_types;
mod request;
mod resp_types;
mod response;
mod stream;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::Result;
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot, RwLock},
};

use request::Request;
use response::Response;

use crate::{
    kvstore::KVStore,
    resp_types::{Array, BulkString, SimpleString},
    stream::{Stream, StreamEntry},
};

async fn process_request(
    request: Request,
    sender: oneshot::Sender<Response>,
    kv_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    stream_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    store: Arc<RwLock<KVStore>>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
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
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Get(_) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Rpush(_, _) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Lpush(_, _) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Lrange(_, _, _) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Llen(_) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Lpop(_, _) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Blpop(_, _) => {
            kv_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Type(key) => {
            let (tx, rx) = oneshot::channel();
            kv_tx.send((Request::Get(key.clone()), tx)).await;
            if let Response::Get(BulkString(Some(_))) = rx.await.unwrap() {
                sender.send(Response::Type(SimpleString("string".to_string())));
            } else {
                let (tx, rx) = oneshot::channel();
                stream_tx.send((Request::Xrange(key, None, None), tx)).await;
                if let Response::Xrange(Array(Some(array))) = rx.await.unwrap() {
                    if !array.is_empty() {
                        sender.send(Response::Type(SimpleString("stream".to_string())));
                    } else {
                        sender.send(Response::Type(SimpleString("none".to_string())));
                    }
                } else {
                    sender.send(Response::Type(SimpleString("none".to_string())));
                }
            }
            Response::Set
        }
        Request::Xadd(_, _, _) => {
            stream_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Xrange(_, _, _) => {
            stream_tx.send((request, sender)).await;
            Response::Set
        }
        Request::Xread(_, _) => {
            stream_tx.send((request, sender)).await;
            Response::Set
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    kv_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    stream_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    store: Arc<RwLock<KVStore>>,
    stream_store: Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>,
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
            kv_tx.clone(),
            stream_tx.clone(),
            Arc::clone(&store),
            Arc::clone(&stream_store),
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
    let mut stream = Stream::new();
    let stream_store = Arc::new(Mutex::new(HashMap::new()));

    let kv_tx = store.tx.clone();
    tokio::spawn(async move {
        store.process().await;
    });

    let stream_tx = stream.tx.clone();
    tokio::spawn(async move {
        stream.process().await;
    });

    loop {
        let (socket, _) = listener.accept().await?;
        let kv_tx = kv_tx.clone();
        let stream_tx = stream_tx.clone();
        let deprecated_store = Arc::clone(&deprecated_store);
        let stream_store = Arc::clone(&stream_store);
        tokio::spawn(async move {
            handle_connection(socket, kv_tx, stream_tx, deprecated_store, stream_store)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
