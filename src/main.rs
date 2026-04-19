#![allow(unused_imports)]
use anyhow::Result;
use bytes::Bytes;
use nom::{
    AsChar, IResult, Parser,
    branch::alt,
    bytes::complete::{tag, take, take_while},
    character::complete::{self, char, crlf},
    combinator::all_consuming,
    error::ParseError,
    multi::{many0, many1},
    sequence::{delimited, preceded, terminated},
};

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

        tokio::spawn(async move {
            if let Err(e) = handle_stream(stream).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_stream(mut stream: TcpStream) -> Result<()> {
    let mut buf = [0; 1024];

    loop {
        let num_bytes_read = stream.read(&mut buf).await?;

        if num_bytes_read == 0 {
            break;
        }

        dbg!(
            "input buf: {}",
            String::from_utf8_lossy(&buf[..num_bytes_read])
        );

        let (_, command) = all_consuming(parse_command)
            .parse(&buf[..num_bytes_read])
            .map_err(|err| nom::Err::Error(err.to_string()))?;

        println!("command: {:?}", command);

        match command {
            Command::Ping => stream.write_all(b"+PONG\r\n").await?,
            Command::Echo { val } => {
                stream
                    .write_all(format!("${}\r\n{}\r\n", val.len(), val).as_bytes())
                    .await?;
            }
        }
    }

    Ok(())
}

#[derive(Debug)]
enum Command {
    Ping,
    Echo { val: String },
}

#[derive(Debug)]
enum RespElement {
    SimpleString { _val: String },
    BulkString { val: String },
}

fn parse_command(input: &[u8]) -> IResult<&[u8], Command> {
    println!("parse_command");
    resp_array
        .map_res(|v| {
            if v.is_empty() {
                return Err(nom::error::Error::new(
                    "vec returned by resp_array is empty".to_string(),
                    nom::error::ErrorKind::MapRes,
                ));
            }

            match &v[0] {
                RespElement::BulkString { val } => match val.to_ascii_uppercase().as_str() {
                    "PING" => Ok(Command::Ping),
                    "ECHO"
                        if v.len() > 1 && matches!(&v[1], RespElement::BulkString { val: _ }) =>
                    {
                        let RespElement::BulkString { val } = &v[1] else {
                            return Err(nom::error::Error::new(
                                String::from_utf8_lossy(input).to_string(),
                                nom::error::ErrorKind::MapRes,
                            ));
                        };
                        let val = val.to_owned();
                        Ok(Command::Echo { val })
                    }
                    cmd => {
                        let cmd = String::from(cmd);

                        Err(nom::error::Error::new(
                            format!("parse_command: {}", cmd),
                            nom::error::ErrorKind::MapRes,
                        ))
                    }
                },
                RespElement::SimpleString { _val: _ } => todo!(),
            }
        })
        .parse(input)
}

fn resp_array(input: &[u8]) -> IResult<&[u8], Vec<RespElement>> {
    println!("resp_array");
    preceded(char('*'), (complete::usize, crlf, many0(resp_element)))
        .map_res(|(count, _, v)| {
            println!("resp_array count={}", count);
            println!("resp_array vec.len={}", v.len());

            if count != v.len() {
                return Err(nom::error::Error::new(
                    input,
                    nom::error::ErrorKind::Many0Count,
                ));
            }

            Ok(v)
        })
        .parse(input)
}

/// This will eventually parse all the valid RespElement types
fn resp_element(input: &[u8]) -> IResult<&[u8], RespElement> {
    println!("resp_element");

    alt((resp_simple_string, resp_bulk_string)).parse(input)
}

fn resp_bulk_string(input: &[u8]) -> IResult<&[u8], RespElement> {
    let (input, byte_count) = preceded(char('$'), complete::usize).parse(input)?;

    delimited(crlf, take(byte_count), crlf)
        .map(|val| {
            let val = String::from_utf8_lossy(val).to_string().to_owned();

            RespElement::BulkString { val }
        })
        .parse(input)
}

fn resp_simple_string(input: &[u8]) -> IResult<&[u8], RespElement> {
    delimited(char('+'), take_while(|c| c != b'\r' && c != b'\n'), crlf)
        .map(|val| {
            let val = String::from_utf8_lossy(val).to_string().to_owned();

            let res = RespElement::SimpleString { _val: val };

            dbg!(&res);

            res
        })
        .parse(input)
}
