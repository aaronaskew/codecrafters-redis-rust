use anyhow::Result;
use bytes::Bytes;
use nom::{Parser, combinator::all_consuming};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

pub mod parse;
pub mod resp;

use crate::{parse::parse_command, resp::*};

type Db = Arc<Mutex<HashMap<String, RedisValue>>>;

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

        let (_, command) = all_consuming(parse_command)
            .parse(&buf[..num_bytes_read])
            .map_err(|err| nom::Err::Error(err.to_string()))?;

        println!("command: {:?}", command);

        run(command, &db, &mut stream).await?;
    }

    Ok(())
}

async fn run(command: Command, db: &Db, stream: &mut TcpStream) -> Result<()> {
    match command {
        Command::Ping => stream.write_all(b"+PONG\r\n").await?,
        Command::Echo { val } => {
            stream.write_all(&resp_bulk_string(Some(val))).await?;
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
                let db_lock = db.lock().unwrap();

                let redis_value = db_lock.get(&key).cloned();

                if let Some(redis_value) = redis_value {
                    if let Some(expiration) = redis_value.expiration {
                        let now = Instant::now();
                        let expiration_time = redis_value.timestamp + expiration;
                        if now < expiration_time {
                            value = Some(redis_value.data);
                        } else {
                            value = None;
                        }
                    } else {
                        value = Some(redis_value.data);
                    }
                } else {
                    value = None;
                }
            }

            stream
                .write_all(&resp_bulk_string(value.map(|value| match value {
                    RedisData::String { data } => String::from_utf8_lossy(&data).into(),
                    _ => unimplemented!(),
                })))
                .await?;
        }
        Command::RPush { key, vals } => {
            let length;

            {
                let mut db_lock = db.lock().unwrap();

                let mut insert_new_list = false;

                let list = if let Some(value) = db_lock.get_mut(&key) {
                    match &mut value.data {
                        RedisData::List { list } => list,
                        _ => unimplemented!(),
                    }
                } else {
                    insert_new_list = true;
                    &mut VecDeque::new()
                };

                for val in vals {
                    list.push_back(val);
                }
                length = list.len();

                if insert_new_list {
                    let list = list.to_owned();
                    db_lock.insert(key, RedisValue::new(RedisData::List { list }, None));
                }
            }

            stream.write_all(&resp_integer(length as i64)).await?;
        }
        Command::LRange { key, start, stop } => {
            let mut start = start;
            let mut stop = stop;

            let mut result_vec: Vec<RespElement> = vec![];

            // Mutex block
            {
                let db_lock = db.lock().unwrap();

                if let Some(RedisValue {
                    data,
                    timestamp: _,
                    expiration: _,
                }) = db_lock.get(&key)
                    && let RedisData::List { list } = data
                {
                    if start < 0 {
                        start = (start + list.len() as i64).max(0);
                    }

                    if stop < 0 {
                        stop = (stop + list.len() as i64).min(list.len() as i64 - 1);
                    }

                    if start < list.len() as i64 && start <= stop {
                        for val in list.iter().take((stop as usize) + 1).skip(start as usize) {
                            let val = val.clone();

                            result_vec.push(RespElement::BulkString {
                                val: String::from_utf8_lossy(&val).into(),
                            });
                        }
                    }
                }
            }

            stream.write_all(&resp_array(result_vec)).await?;
        }
        Command::LPush { key, vals } => {
            let length;

            {
                let mut db_lock = db.lock().unwrap();

                let mut insert_new_list = false;

                let list = if let Some(value) = db_lock.get_mut(&key) {
                    match &mut value.data {
                        RedisData::List { list } => list,
                        _ => unimplemented!(),
                    }
                } else {
                    insert_new_list = true;
                    &mut VecDeque::new()
                };

                for val in vals {
                    list.push_front(val);
                }
                length = list.len();

                if insert_new_list {
                    let list = list.to_owned();
                    db_lock.insert(key, RedisValue::new(RedisData::List { list }, None));
                }
            }

            stream.write_all(&resp_integer(length as i64)).await?;
        }
        Command::LLen { key } => {
            let mut length = 0;

            {
                let db_lock = db.lock().unwrap();

                if let Some(value) = db_lock.get(&key)
                    && let RedisData::List { list } = &value.data
                {
                    length = list.len();
                }
            }

            stream.write_all(&resp_integer(length as i64)).await?;
        }
        Command::LPop { key, count } => {
            let byte_string_result: Bytes;

            {
                let mut db_lock = db.lock().unwrap();

                if let Some(count) = count {
                    let mut result_vec = vec![];

                    if let Some(value) = db_lock.get_mut(&key)
                        && let RedisData::List { list } = &mut value.data
                        && !list.is_empty()
                    {
                        let count = count.min(list.len());

                        for _ in 0..count {
                            result_vec.push(RespElement::BulkString {
                                val: String::from_utf8_lossy(&list.pop_front().unwrap()).into(),
                            });
                        }
                    }

                    byte_string_result = resp_array(result_vec);
                } else {
                    let mut result = None;

                    if let Some(value) = db_lock.get_mut(&key)
                        && let RedisData::List { list } = &mut value.data
                        && !list.is_empty()
                    {
                        result = Some(String::from_utf8_lossy(&list.pop_front().unwrap()).into());
                    }

                    byte_string_result = resp_bulk_string(result);
                }
            }

            stream.write_all(&byte_string_result).await?;
        }
        Command::BLPop { key, timeout } => {
            println!("key: {key} timeout: {timeout:?}");

            let mut byte_string = resp_null_array();

            {
                let mut db_lock = db.lock().unwrap();

                // let start_time = Instant::now();

                // loop {
                let Some(value) = db_lock.get_mut(&key) else {
                    panic!("can't get value with key: {key}");
                };

                let RedisData::List { list } = &mut value.data else {
                    panic!("can't get list ");
                };

                println!("list {key} exists");

                // }

                // {

                //     if let Some(value) = list.pop_front() {
                //         println!("popped a thing: {}", String::from_utf8_lossy(&value));

                //         byte_string = resp_array(vec![
                //             RespElement::BulkString { val: key },
                //             RespElement::BulkString {
                //                 val: String::from_utf8_lossy(&value).into(),
                //             },
                //         ]);

                //         break;
                //     } else {
                //         println!("list is empty");
                //     }
                //     // } else if let Some(timeout) = timeout
                //     //     && Instant::now() > start_time + timeout
                //     // {
                //     //     break;
                //     // }
                // }
            }

            stream.write_all(&byte_string).await?;
        }
    }
    Ok(())
}
