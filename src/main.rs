#![allow(unused_imports)]
use std::io::{Read, Result, Write};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

async fn handle_connection(mut socket: TcpStream) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = socket.read(&mut buffer).await?;
        if size == 0 {
            break;
        }
        socket.write_all(b"+PONG\r\n").await?;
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
