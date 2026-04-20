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
    collections::HashMap,
    io::{Read, Write},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

type Db = Arc<Mutex<HashMap<String, Bytes>>>;

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6379").await?;

    // println!("listening on 127.0.0.1:6379");

    let db: Db = Arc::new(Mutex::new(HashMap::new()));

    loop {
        let (stream, _) = listener.accept().await?;

        let db = db.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_socket(stream, db).await {
                eprintln!("Error: {}", e);
            }
        });
    }
}

async fn handle_socket(mut stream: TcpStream, db: Db) -> Result<()> {
    let mut buf = [0; 1024];

    loop {
        let num_bytes_read = stream.read(&mut buf).await?;

        if num_bytes_read == 0 {
            break;
        }

        // dbg!(
        //     "input buf: {}",
        //     String::from_utf8_lossy(&buf[..num_bytes_read])
        // );

        let (_, command) = all_consuming(parse_command)
            .parse(&buf[..num_bytes_read])
            .map_err(|err| nom::Err::Error(err.to_string()))?;

        println!("command: {:?}", command);

        match command {
            Command::Ping => stream.write_all(b"+PONG\r\n").await?,
            Command::Echo { val } => {
                stream.write_all(&resp_bulk_string(val)).await?;
            }
            Command::Set { key, val } => {
                {
                    let mut db = db.lock().unwrap();
                    db.insert(key, val);
                }
                stream
                    .write_all(&resp_simple_string("OK".to_string())?)
                    .await?;
            }
            Command::Get { key } => {
                let value;

                {
                    let db = db.lock().unwrap();

                    value = db.get(&key).cloned();
                }

                let response = if let Some(val) = value {
                    resp_bulk_string(String::from_utf8_lossy(&val).into())
                } else {
                    null_bulk_string()
                };

                stream.write_all(&response).await?;
            }
        }
    }

    Ok(())
}

#[derive(thiserror::Error, Debug)]
enum RespError {
    #[error("string contains \\r or \\n")]
    SimpleStringInvalidChar,
}

fn null_bulk_string() -> Bytes {
    "$-1\r\n".into()
}

fn resp_simple_string(input: String) -> Result<Vec<u8>, RespError> {
    if input.chars().any(|c| c == '\r' || c == '\n') {
        return Err(RespError::SimpleStringInvalidChar);
    }

    Ok(format!("+{input}\r\n").as_bytes().into())
}

fn resp_bulk_string(input: String) -> Bytes {
    format!("${}\r\n{}\r\n", input.len(), input).into()
}

#[derive(Debug)]
enum Command {
    Ping,
    Echo { val: String },
    Set { key: String, val: Bytes },
    Get { key: String },
}

#[derive(Debug)]
enum RespElement {
    SimpleString { _val: String },
    BulkString { val: String },
}

fn parse_command(input: &[u8]) -> IResult<&[u8], Command> {
    // println!("parse_command");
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
                    "SET"
                        if v.len() > 2
                            && matches!(&v[1], RespElement::BulkString { val: _ })
                            && matches!(&v[2], RespElement::BulkString { val: _ }) =>
                    {
                        let RespElement::BulkString { val: key } = &v[1] else {
                            panic!()
                        };
                        let RespElement::BulkString { val } = &v[2] else {
                            panic!()
                        };

                        Ok(Command::Set {
                            key: key.clone(),
                            val: Bytes::from(val.clone()),
                        })
                    }
                    "GET" if v.len() > 1 && matches!(&v[1], RespElement::BulkString { val: _ }) => {
                        let RespElement::BulkString { val: key } = &v[1] else {
                            panic!()
                        };

                        Ok(Command::Get { key: key.clone() })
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
    // println!("resp_array");
    preceded(char('*'), (complete::usize, crlf, many0(resp_element)))
        .map_res(|(count, _, v)| {
            // println!("resp_array count={}", count);
            // println!("resp_array vec.len={}", v.len());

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
    // println!("resp_element");

    alt((parse_resp_simple_string, parse_resp_bulk_string)).parse(input)
}

fn parse_resp_bulk_string(input: &[u8]) -> IResult<&[u8], RespElement> {
    let (input, byte_count) = preceded(char('$'), complete::usize).parse(input)?;

    delimited(crlf, take(byte_count), crlf)
        .map(|val| {
            let val = String::from_utf8_lossy(val).to_string().to_owned();

            RespElement::BulkString { val }
        })
        .parse(input)
}

fn parse_resp_simple_string(input: &[u8]) -> IResult<&[u8], RespElement> {
    delimited(char('+'), take_while(|c| c != b'\r' && c != b'\n'), crlf)
        .map(|val| {
            let val = String::from_utf8_lossy(val).to_string().to_owned();

            RespElement::SimpleString { _val: val }
        })
        .parse(input)
}
