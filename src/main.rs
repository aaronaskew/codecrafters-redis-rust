#![allow(unused_imports)]
use anyhow::Result;
use std::{
    io::{Read, Write},
    time::Duration,
};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;

    println!("listening on 127.0.0.1:6379");

    loop {
        let (stream, _) = listener.accept().await?;

        tokio::spawn(async move { handle_stream(stream).await });
    }
}

async fn handle_stream(stream: tokio::net::TcpStream) -> Result<()> {
    println!("accepted new connection from: {}", stream.peer_addr()?);

    let mut stream = stream.into_std()?;

    // println!("read_timeout: {:?}", stream.read_timeout()?);
    // stream.set_read_timeout(Some(Duration::from_millis(10000)))?;
    // println!("read_timeout: {:?}", stream.read_timeout()?);

    let mut buf = [0; 512];

    loop {
        let read_count = stream.read(&mut buf)?;

        // println!("read_count={read_count}");
        // println!("{:?}", String::from_utf8_lossy(&buf));

        // if read_count == 0 {
        //     break;
        // }

        stream.write_all(b"+PONG\r\n")?;
    }

    println!("closing stream from: {}", stream.peer_addr()?);

    Ok(())
}
