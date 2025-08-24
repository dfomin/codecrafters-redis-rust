use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Error, Result};
use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

mod request;

use request::Request;

enum Response<'a> {
    Pong,
    Echo(&'a str),
    Set,
    Get(Option<String>),
}

impl<'a> Response<'a> {
    async fn write_to(&self, socket: &mut TcpStream) -> Result<()> {
        let mut buf = BytesMut::new();
        match self {
            Self::Pong => buf.extend_from_slice(b"+PONG\r\n"),
            Self::Echo(echo) => {
                buf.extend_from_slice(format!("${}\r\n{}\r\n", echo.len(), echo).as_bytes());
            }
            Self::Set => buf.extend_from_slice(b"+OK\r\n"),
            Self::Get(Some(value)) => {
                buf.extend_from_slice(format!("${}\r\n{}\r\n", value.len(), value).as_bytes());
            }
            Self::Get(None) => {
                buf.extend_from_slice(b"$-1\r\n");
            }
        }
        socket.write_all(&buf).await.map_err(Error::from)
    }
}

fn process_request<'a>(
    request: Request<'a>,
    store: Arc<Mutex<HashMap<String, String>>>,
) -> Response<'a> {
    match request {
        Request::Ping => Response::Pong,
        Request::Echo(echo) => Response::Echo(echo),
        Request::Set(key, value) => {
            let mut unlocked_store = store.lock().unwrap();
            unlocked_store.insert(key.to_string(), value.to_string());
            Response::Set
        }
        Request::Get(key) => {
            let unlocked_store = store.lock().unwrap();
            let value = unlocked_store.get(key);
            Response::Get(value.cloned())
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    store: Arc<Mutex<HashMap<String, String>>>,
) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        let request = Request::parse(&buffer[..size])?;
        let response = process_request(request, Arc::clone(&store));
        response.write_to(&mut socket).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    let store = Arc::new(Mutex::new(HashMap::new()));

    loop {
        let (socket, _) = listener.accept().await?;
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            handle_connection(socket, store)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
