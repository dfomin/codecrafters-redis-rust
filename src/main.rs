mod redis_types;
mod request;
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

fn process_request<'a>(
    request: Request<'a>,
    store: Arc<Mutex<HashMap<String, (String, Option<SystemTime>)>>>,
) -> Response<'a> {
    match request {
        Request::Ping => Response::Pong,
        Request::Echo(echo) => Response::Echo(redis_types::BulkString(Some(echo))),
        Request::Set(key, value, expire) => {
            let mut unlocked_store = store.lock().unwrap();
            unlocked_store.insert(key.to_string(), (value.to_string(), expire));
            Response::Set
        }
        Request::Get(key) => {
            let unlocked_store = store.lock().unwrap();
            match unlocked_store.get(key) {
                Some((value, Some(expire))) if *expire > SystemTime::now() => {
                    Response::Get(Some(value.clone()))
                }
                Some((value, None)) => Response::Get(Some(value.clone())),
                _ => Response::Get(None),
            }
        }
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    store: Arc<Mutex<HashMap<String, (String, Option<SystemTime>)>>>,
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
