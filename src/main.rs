#![allow(unused_imports)]
use std::io::{Read, Result, Write};
use std::net::{TcpListener, TcpStream};

fn handle_connection(mut stream: TcpStream) -> Result<()> {
    loop {
        let mut buffer = [0u8; 1024];
        let size = stream.read(&mut buffer)?;
        if size == 0 {
            break;
        }
        stream.write_all(b"+PONG\r\n")?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").expect("Listener should be created");

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                handle_connection(stream)?;
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    Ok(())
}
