mod kvstore;
mod redis_list;
mod redis_stream;
mod redis_string;
mod redis_types;
mod request;
mod resp_types;
mod response;

use std::fs;

use anyhow::{anyhow, Result};
use clap::Parser;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
};

use request::Request;

use crate::{kvstore::KVStore, request::RequestType, resp_types::RespType, response::Message};

fn send_and_check(sender: oneshot::Sender<Message>, response: Message) -> Result<()> {
    sender
        .send(response)
        .map_err(|_| anyhow!("Can't send response"))?;
    Ok(())
}

async fn process_request(
    request: Request,
    sender: oneshot::Sender<Message>,
    kv_tx: mpsc::Sender<(RequestType, oneshot::Sender<Message>)>,
    transaction_context: &mut Option<Vec<Request>>,
    replica: bool,
) -> Result<()> {
    if let Some(requests) = transaction_context {
        if !matches!(request, Request::Exec) && !matches!(request, Request::Discard) {
            requests.push(request);
            send_and_check(sender, Message::Resp(RespType::simple("QUEUED")))?;
            return Ok(());
        }
    }

    match request {
        Request::Ping => send_and_check(sender, Message::Resp(RespType::simple("PONG")))?,
        Request::Echo(echo) => send_and_check(sender, Message::Resp(RespType::bulk(echo)))?,
        Request::Set(_, _, _)
        | Request::Get(_)
        | Request::Rpush(_, _)
        | Request::Lpush(_, _)
        | Request::Lrange(_, _, _)
        | Request::Llen(_)
        | Request::Lpop(_, _)
        | Request::Blpop(_, _)
        | Request::Xadd(_, _, _)
        | Request::Xrange(_, _, _)
        | Request::Xread(_, _)
        | Request::Incr(_) => kv_tx.send((RequestType::Single(request), sender)).await?,
        Request::Multi => {
            *transaction_context = Some(Vec::new());
            send_and_check(sender, Message::Resp(RespType::simple("OK")))?
        }
        Request::Exec => {
            if let Some(requests) = transaction_context.take() {
                kv_tx
                    .send((RequestType::Transaction(requests), sender))
                    .await?
            } else {
                send_and_check(sender, RespType::error("EXEC without MULTI").into())?
            }
        }
        Request::Discard => {
            if let Some(_) = transaction_context.take() {
                send_and_check(sender, RespType::simple("OK").into())?
            } else {
                send_and_check(sender, RespType::error("DISCARD without MULTI").into())?
            }
        }
        Request::Type(key) => {
            let (tx, rx) = oneshot::channel();
            kv_tx
                .send((RequestType::Single(Request::Type(key.clone())), tx))
                .await?;
            send_and_check(sender, rx.await?)?;
        }
        Request::Info => {
            if replica {
                send_and_check(sender, RespType::bulk("role:slave\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\nmaster_repl_offset:0").into())?
            } else {
                send_and_check(sender, RespType::bulk("role:master\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\nmaster_repl_offset:0").into())?
            }
        }
        Request::Replconf => send_and_check(sender, RespType::simple("OK").into())?,
        Request::Psync => {
            let rdb = fs::read("empty.rdb")?;
            let mut content = Vec::new();
            content.extend_from_slice(format!("${}\r\n", rdb.len()).as_bytes());
            content.extend_from_slice(rdb.as_slice());
            send_and_check(
                sender,
                Message::Raw(
                    RespType::simple("FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0"),
                    content,
                ),
            )?
        }
    }
    Ok(())
}

async fn write_response(socket: &mut TcpStream, message: Message) -> Result<()> {
    match message {
        Message::Resp(response) => {
            response.write_to(socket).await?;
            Ok(())
        }
        Message::Raw(response, content) => {
            response.write_to(socket).await?;
            socket.write(&content).await?;
            Ok(())
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    kv_tx: mpsc::Sender<(RequestType, oneshot::Sender<Message>)>,
    replica: bool,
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
            &mut transaction_context,
            replica,
        )
        .await?;
        write_response(&mut socket, rx_client.await?).await?
    }
}

async fn receive_response(stream: &mut TcpStream, expected: &[u8]) -> Result<()> {
    let mut buffer = [0u8; 1024];
    let size = stream.read(&mut buffer).await?;
    if size == 0 {
        return Err(anyhow!("Master closed connection"));
    }
    let data = buffer[..size].to_vec();
    if data != expected {
        return Err(anyhow!(format!(
            "Unexpected response from master: {:?}",
            data
        )));
    }
    Ok(())
}

async fn connect_to_master(master: &str, port: u64) -> Result<()> {
    let mut stream = TcpStream::connect(master).await?;
    RespType::array(vec![RespType::bulk("PING")])
        .write_to(&mut stream)
        .await?;
    receive_response(&mut stream, b"+PONG\r\n").await?;
    RespType::array(vec![
        RespType::bulk("REPLCONF"),
        RespType::bulk("listening-port"),
        RespType::bulk(port.to_string()),
    ])
    .write_to(&mut stream)
    .await?;
    receive_response(&mut stream, b"+OK\r\n").await?;
    RespType::array(vec![
        RespType::bulk("REPLCONF"),
        RespType::bulk("capa"),
        RespType::bulk("psync2"),
    ])
    .write_to(&mut stream)
    .await?;
    receive_response(&mut stream, b"+OK\r\n").await?;
    RespType::array(vec![
        RespType::bulk("PSYNC"),
        RespType::bulk("?"),
        RespType::bulk("-1"),
    ])
    .write_to(&mut stream)
    .await?;
    Ok(())
}

#[derive(Parser, Debug)]
struct Args {
    #[arg(short, long, default_value_t = 6379)]
    port: u64,

    #[arg(short, long)]
    replicaof: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let port = args.port;
    let master = args.replicaof.map(|s| s.replace(" ", ":"));
    let replica = master.is_some();
    let listener = TcpListener::bind(format!("127.0.0.1:{port}")).await?;
    let mut store = KVStore::new();

    if let Some(master) = master {
        connect_to_master(&master, port).await?;
    }

    let kv_tx = store.tx.clone();
    tokio::spawn(async move { store.process().await });

    loop {
        let (socket, _) = listener.accept().await?;
        let kv_tx = kv_tx.clone();
        tokio::spawn(async move {
            handle_connection(socket, kv_tx, replica)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
