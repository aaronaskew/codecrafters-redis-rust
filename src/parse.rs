use std::time::Duration;

use nom::{
    IResult, Parser,
    branch::alt,
    bytes::complete::{take, take_while},
    character::complete::{self, char, crlf},
    multi::many0,
    sequence::{delimited, preceded},
};

use bytes::Bytes;

use crate::resp::*;

pub fn parse_command(input: &[u8]) -> IResult<&[u8], Command> {
    // println!("parse_command");
    parse_resp_array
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
                        if v.len() >= 3
                            && let RespElement::BulkString { val: key } = &v[1]
                            && let RespElement::BulkString { val } = &v[2] =>
                    {
                        let mut value = RedisValue::new(
                            RedisData::String {
                                data: Bytes::from(val.clone()),
                            },
                            None,
                        );

                        if v.len() >= 5
                            && let RespElement::BulkString {
                                val: expiration_option,
                            } = &v[3]
                            && let RespElement::BulkString {
                                val: expiration_time,
                            } = &v[4]
                        {
                            match expiration_option.to_uppercase().as_str() {
                                "PX" => {
                                    value.expiration = Some(Duration::from_millis(
                                        expiration_time.parse().unwrap(),
                                    ));
                                }
                                "EX" => {
                                    value.expiration =
                                        Some(Duration::from_secs(expiration_time.parse().unwrap()));
                                }
                                _ => unimplemented!(),
                            }
                        }

                        Ok(Command::Set {
                            key: key.clone(),
                            val: value,
                        })
                    }
                    "GET" if v.len() > 1 && matches!(&v[1], RespElement::BulkString { val: _ }) => {
                        let RespElement::BulkString { val: key } = &v[1] else {
                            panic!()
                        };

                        Ok(Command::Get { key: key.clone() })
                    }
                    "RPUSH"
                        if v.len() >= 3
                            && let RespElement::BulkString { val: key } = &v[1] =>
                    {
                        let vals = v[2..]
                            .iter()
                            .filter_map(|val| {
                                if let RespElement::BulkString { val } = val {
                                    Some(Bytes::from(val.clone()))
                                } else {
                                    None
                                }
                            })
                            .collect::<Vec<_>>();

                        Ok(Command::RPush {
                            key: key.into(),
                            vals,
                        })
                    }
                    "LRANGE"
                        if v.len() == 4
                            && let RespElement::BulkString { val: key } = &v[1]
                            && let RespElement::BulkString { val: start } = &v[2]
                            && let RespElement::BulkString { val: stop } = &v[3]
                            && let Ok(start) = start.parse::<i64>()
                            && let Ok(stop) = stop.parse::<i64>() =>
                    {
                        Ok(Command::LRange {
                            key: key.into(),
                            start,
                            stop,
                        })
                    }
                    "LPUSH"
                        if v.len() >= 3
                            && let RespElement::BulkString { val: key } = &v[1] =>
                    {
                        let vals = v[2..]
                            .iter()
                            .filter_map(|val| {
                                if let RespElement::BulkString { val } = val {
                                    Some(Bytes::from(val.clone()))
                                } else {
                                    None
                                }
                            })
                            .collect::<Vec<_>>();

                        Ok(Command::LPush {
                            key: key.into(),
                            vals,
                        })
                    }
                    "LLEN"
                        if v.len() == 2
                            && let RespElement::BulkString { val: key } = &v[1] =>
                    {
                        Ok(Command::LLen { key: key.into() })
                    }
                    "LPOP"
                        if (v.len() == 2 || v.len() == 3)
                            && let RespElement::BulkString { val: key } = &v[1] =>
                    {
                        let count = if v.len() == 3
                            && let RespElement::BulkString { val: count } = &v[2]
                            && let Ok(count) = count.parse()
                        {
                            Some(count)
                        } else {
                            None
                        };

                        Ok(Command::LPop {
                            key: key.into(),
                            count,
                        })
                    }
                    "BLPOP"
                        if v.len() == 3
                            && let RespElement::BulkString { val: key } = &v[1]
                            && let RespElement::BulkString { val: timeout } = &v[2] =>
                    {
                        Ok(Command::BLPop {
                            key: key.into(),
                            timeout: if timeout == "0" {
                                None
                            } else {
                                Some(Duration::from_secs_f32(timeout.parse().unwrap()))
                            },
                        })
                    }
                    _cmd => Err(nom::error::Error::new(
                        String::from_utf8_lossy(input).into(),
                        nom::error::ErrorKind::MapRes,
                    )),
                },
                RespElement::SimpleString { _val: _ } => todo!(),
                RespElement::Integer { val: _ } => todo!(),
            }
        })
        .parse(input)
}

fn parse_resp_array(input: &[u8]) -> IResult<&[u8], Vec<RespElement>> {
    // println!("resp_array");
    preceded(
        char('*'),
        (complete::usize, crlf, many0(parse_resp_element)),
    )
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
fn parse_resp_element(input: &[u8]) -> IResult<&[u8], RespElement> {
    alt((
        parse_resp_simple_string,
        parse_resp_bulk_string,
        parse_resp_integer,
    ))
    .parse(input)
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

fn parse_resp_integer(input: &[u8]) -> IResult<&[u8], RespElement> {
    delimited(char(':'), complete::i64, crlf)
        .map(|val| RespElement::Integer { val })
        .parse(input)
}
