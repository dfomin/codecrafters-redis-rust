use bytes::BytesMut;
use std::io::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

enum Request<'a> {
    Ping,
    Echo(&'a str),
}

impl<'a> Request<'a> {
    fn parse(data: &'a str) -> Option<Request<'a>> {
        if &data[..1] == "*" {
            let mut parts = data[1..].split("\r\n");
            let _count = parts.next().unwrap().parse::<i32>().unwrap();
            let values = parts.collect::<Vec<_>>();
            if values.len() == 3 && values[1].to_lowercase() == "ping" {
                Some(Request::Ping)
            } else if values.len() == 5 && values[1].to_lowercase() == "echo" {
                Some(Request::Echo(values[3]))
            } else {
                None
            }
        } else {
            None
        }
    }
}

enum Response<'a> {
    Pong,
    Echo(&'a str),
}

impl<'a> Response<'a> {
    async fn write_to(&self, socket: &mut TcpStream) -> Result<()> {
        let mut buf = BytesMut::new();
        match self {
            Self::Pong => buf.extend_from_slice(b"+PONG\r\n"),
            Self::Echo(echo) => {
                buf.extend_from_slice(format!("${}\r\n{}\r\n", echo.len(), echo).as_bytes());
            }
        }
        socket.write_all(&buf).await
    }
}

async fn process_request<'a>(request: Request<'a>) -> Response<'a> {
    match request {
        Request::Ping => Response::Pong,
        Request::Echo(echo) => Response::Echo(echo),
    }
}

async fn handle_connection(mut socket: TcpStream) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        let data = std::str::from_utf8(&buffer[..size]).expect("Input should be utf8 string");
        if let Some(request) = Request::parse(data) {
            let response = process_request(request).await;
            response.write_to(&mut socket).await?;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;

    loop {
        let (socket, _) = listener.accept().await?;
        tokio::spawn(async move {
            handle_connection(socket)
                .await
                .expect("Connection is handled correctly");
        });
    }
}
