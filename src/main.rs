mod kvstore;
mod redis_types;
mod request;
mod resp_types;
mod response;
mod stream;

use anyhow::{anyhow, Result};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
};

use request::Request;
use response::Response;

use crate::{
    kvstore::KVStore,
    resp_types::{Array, BulkString, RespType, SimpleError, SimpleString},
    stream::Stream,
};

fn send_and_check(sender: oneshot::Sender<Response>, response: Response) -> Result<()> {
    sender
        .send(response)
        .map_err(|_| anyhow!("Can't send response"))?;
    Ok(())
}

async fn process_request(
    request: Request,
    sender: oneshot::Sender<Response>,
    kv_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    stream_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    transaction_context: &mut Option<Vec<Request>>,
) -> Result<()> {
    match request {
        Request::Ping => send_and_check(sender, Response::Pong)?,
        Request::Echo(echo) => {
            send_and_check(sender, Response::Echo(BulkString(Some(echo.to_string()))))?
        }
        Request::Set(_, _, _)
        | Request::Get(_)
        | Request::Rpush(_, _)
        | Request::Lpush(_, _)
        | Request::Lrange(_, _, _)
        | Request::Llen(_)
        | Request::Lpop(_, _)
        | Request::Blpop(_, _)
        | Request::Incr(_) => kv_tx.send((request, sender)).await?,
        Request::Multi => {
            *transaction_context = Some(Vec::new());
            send_and_check(sender, Response::Multi(SimpleString("OK".to_string())))?
        }
        Request::Exec => {
            if let Some(_) = transaction_context {
                *transaction_context = None;
                send_and_check(sender, Response::Exec(RespType::array(Vec::new())))?
            } else {
                send_and_check(
                    sender,
                    Response::Exec(RespType::error("EXEC without MULTI")),
                )?
            }
        }
        Request::Type(key) => {
            let (tx, rx) = oneshot::channel();
            kv_tx.send((Request::Get(key.clone()), tx)).await?;
            if let Response::Get(BulkString(Some(_))) = rx.await? {
                send_and_check(sender, Response::Type(SimpleString("string".to_string())))?;
            } else {
                let (tx, rx) = oneshot::channel();
                stream_tx
                    .send((Request::Xrange(key, None, None), tx))
                    .await?;
                let response_string = if let Response::Xrange(Array(Some(array))) = rx.await? {
                    if !array.is_empty() {
                        "stream"
                    } else {
                        "none"
                    }
                } else {
                    "none"
                };
                send_and_check(
                    sender,
                    Response::Type(SimpleString(response_string.to_string())),
                )?;
            }
        }
        Request::Xadd(_, _, _) | Request::Xrange(_, _, _) | Request::Xread(_, _) => {
            stream_tx.send((request, sender)).await?
        }
    }
    Ok(())
}

async fn handle_connection(
    mut socket: TcpStream,
    kv_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
    stream_tx: mpsc::Sender<(Request, oneshot::Sender<Response>)>,
) -> Result<()> {
    let mut transaction_context: Option<Vec<Request>> = None;
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            return Ok(());
        }
        let (tx_client, rx_client) = oneshot::channel();
        let data = buffer[..size].to_vec();
        let request = Request::parse(&data)?;
        process_request(
            request,
            tx_client,
            kv_tx.clone(),
            stream_tx.clone(),
            &mut transaction_context,
        )
        .await?;
        let response = rx_client.await?;
        response.write_to(&mut socket).await?;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    let mut store = KVStore::new();
    let mut stream = Stream::new();

    let kv_tx = store.tx.clone();
    tokio::spawn(async move { store.process().await });

    let stream_tx = stream.tx.clone();
    tokio::spawn(async move { stream.process().await });

    loop {
        let (socket, _) = listener.accept().await?;
        let kv_tx = kv_tx.clone();
        let stream_tx = stream_tx.clone();
        tokio::spawn(async move {
            handle_connection(socket, kv_tx, stream_tx)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
