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
    sync::{broadcast, mpsc, oneshot},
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
    transaction_context: &mut Option<Vec<(Request, Vec<u8>)>>,
    replica: bool,
    replica_tx: &broadcast::Sender<Vec<u8>>,
    original_data: Vec<u8>,
    processed_bytes: usize,
) -> Result<bool> {
    if let Some(requests) = transaction_context {
        if !matches!(request, Request::Exec) && !matches!(request, Request::Discard) {
            requests.push((request, original_data));
            send_and_check(sender, RespType::simple("QUEUED").into())?;
            return Ok(false);
        }
    }

    match request {
        Request::Ping => send_and_check(sender, RespType::simple("PONG").into())?,
        Request::Echo(echo) => send_and_check(sender, RespType::bulk(echo).into())?,
        Request::Get(_)
        | Request::Set(_, _, _)
        | Request::Rpush(_, _)
        | Request::Lpush(_, _)
        | Request::Lrange(_, _, _)
        | Request::Llen(_)
        | Request::Lpop(_, _)
        | Request::Blpop(_, _)
        | Request::Xadd(_, _, _)
        | Request::Xrange(_, _, _)
        | Request::Xread(_, _)
        | Request::Incr(_) => {
            if request.is_write() {
                let result = kv_tx.send((RequestType::Single(request), sender)).await?;
                _ = replica_tx.send(original_data);
                result
            } else {
                kv_tx.send((RequestType::Single(request), sender)).await?
            }
        }
        Request::Multi => {
            *transaction_context = Some(Vec::new());
            send_and_check(sender, RespType::simple("OK").into())?
        }
        Request::Exec => {
            if let Some(requests) = transaction_context.take() {
                let write_commands: Vec<_> = requests
                    .iter()
                    .map(|x| match x.0 {
                        Request::Set(_, _, _)
                        | Request::Rpush(_, _)
                        | Request::Lpush(_, _)
                        | Request::Lpop(_, _)
                        | Request::Xadd(_, _, _)
                        | Request::Incr(_) => true,
                        _ => false,
                    })
                    .collect();
                let (requests, data): (Vec<_>, Vec<_>) = requests.into_iter().unzip();
                kv_tx
                    .send((RequestType::Transaction(requests), sender))
                    .await?;
                for (d, is_write) in data.into_iter().zip(write_commands) {
                    if is_write {
                        _ = replica_tx.send(d);
                    }
                }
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
            )?;
            return Ok(true);
        }
        Request::Ack => send_and_check(
            sender,
            RespType::array(vec![
                RespType::bulk("REPLCONF"),
                RespType::bulk("ACK"),
                RespType::bulk(processed_bytes.to_string()),
            ])
            .into(),
        )?,
        Request::Wait(replicas, delay) => {
            send_and_check(
                sender,
                RespType::int(replica_tx.receiver_count() as i64).into(),
            )?;
        }
    }
    Ok(false)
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
    is_connection_to_master: bool,
    is_replica: bool,
    replica_tx: broadcast::Sender<Vec<u8>>,
) -> Result<()> {
    let mut transaction_context: Option<Vec<(Request, Vec<u8>)>> = None;
    let mut replica_rx: Option<broadcast::Receiver<Vec<u8>>> = None;
    let mut data: Vec<u8> = Vec::new();
    let mut processed_bytes = 0;
    loop {
        if let Some(replica_rx) = &mut replica_rx {
            let data = replica_rx.recv().await?;
            socket.write_all(&data).await?
        } else {
            if data.is_empty() {
                let mut buffer = [0u8; 1024];
                let size = socket.read(&mut buffer).await?;
                if size == 0 {
                    return Ok(());
                }
                data.extend_from_slice(&buffer[..size]);
            }
            let (tx_client, rx_client) = oneshot::channel();
            let (request, original_data) = Request::parse(&data)?;
            let should_reply = request.should_reply();
            let original_data_len = original_data.len();
            data.drain(..original_data.len());
            let psync = process_request(
                request,
                tx_client,
                kv_tx.clone(),
                &mut transaction_context,
                is_replica,
                &replica_tx,
                original_data,
                processed_bytes,
            )
            .await?;
            processed_bytes += original_data_len;
            if psync {
                replica_rx = Some(replica_tx.subscribe());
            }
            if !is_connection_to_master || should_reply {
                write_response(&mut socket, rx_client.await?).await?
            }
        }
    }
}

async fn receive_response(stream: &mut TcpStream, expected: usize) -> Result<()> {
    let mut buffer = vec![0u8; expected];
    stream.read_exact(&mut buffer).await?;
    Ok(())
}

async fn connect_to_master(
    master: &str,
    port: u64,
    is_replica: bool,
    kv_tx: mpsc::Sender<(RequestType, oneshot::Sender<Message>)>,
    replica_tx: broadcast::Sender<Vec<u8>>,
) -> Result<()> {
    let mut stream = TcpStream::connect(master).await?;
    RespType::array(vec![RespType::bulk("PING")])
        .write_to(&mut stream)
        .await?;
    receive_response(&mut stream, b"+PONG\r\n".len()).await?;
    RespType::array(vec![
        RespType::bulk("REPLCONF"),
        RespType::bulk("listening-port"),
        RespType::bulk(port.to_string()),
    ])
    .write_to(&mut stream)
    .await?;
    receive_response(&mut stream, b"+OK\r\n".len()).await?;
    RespType::array(vec![
        RespType::bulk("REPLCONF"),
        RespType::bulk("capa"),
        RespType::bulk("psync2"),
    ])
    .write_to(&mut stream)
    .await?;
    receive_response(&mut stream, b"+OK\r\n".len()).await?;
    RespType::array(vec![
        RespType::bulk("PSYNC"),
        RespType::bulk("?"),
        RespType::bulk("-1"),
    ])
    .write_to(&mut stream)
    .await?;
    receive_response(
        &mut stream,
        b"+FULLRESYNC 75cd7bc10c49047e0d163660f3b90625b1af31dc 0\r\n".len(),
    )
    .await?;
    receive_response(&mut stream, 93).await?;
    handle_connection(stream, kv_tx, true, is_replica, replica_tx).await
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
    let is_replica = master.is_some();
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    let mut store = KVStore::new();
    let (replica_tx, _) = broadcast::channel(1024);

    let kv_tx = store.tx.clone();
    tokio::spawn(async move { store.process().await });

    let kv_tx_for_replica = kv_tx.clone();
    let replica_tx_for_replica = replica_tx.clone();

    tokio::spawn(async move {
        if let Some(master) = master {
            connect_to_master(
                &master,
                port,
                is_replica,
                kv_tx_for_replica,
                replica_tx_for_replica,
            )
            .await
            .expect("Connection to master is successful");
        }
    });

    loop {
        let (socket, _) = listener.accept().await?;
        let kv_tx = kv_tx.clone();
        let replica_tx = replica_tx.clone();
        tokio::spawn(async move {
            handle_connection(socket, kv_tx, false, is_replica, replica_tx)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
