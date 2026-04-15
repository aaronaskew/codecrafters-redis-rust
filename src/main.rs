#![allow(unused_imports)]
use anyhow::Result;
use bytes::Bytes;
use std::{
    io::{Read, Write},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;

    println!("listening on 127.0.0.1:6379");

    loop {
        let (stream, _) = listener.accept().await?;

        tokio::spawn(async move { handle_stream(stream).await });
    }
}

async fn handle_stream(mut stream: TcpStream) -> Result<()> {
    loop {
        let mut buf = [0; 1024];

        let num_bytes_read = stream.read(&mut buf).await?;

        if num_bytes_read == 0 {
            break;
        }

        stream.write_all(b"+PONG\r\n").await?;
    }

    Ok(())
}
