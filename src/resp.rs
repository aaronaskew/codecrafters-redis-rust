use anyhow::Result;
use bytes::Bytes;

use std::{
    collections::VecDeque,
    fmt::Display,
    time::{Duration, Instant},
};

#[derive(Debug)]
pub enum Command {
    Ping,
    Echo {
        val: String,
    },
    Set {
        key: String,
        val: RedisValue,
    },
    Get {
        key: String,
    },
    RPush {
        key: String,
        vals: Vec<Bytes>,
    },
    LRange {
        key: String,
        start: i64,
        stop: i64,
    },
    LPush {
        key: String,
        vals: Vec<Bytes>,
    },
    LLen {
        key: String,
    },
    LPop {
        key: String,
        count: Option<usize>,
    },
    BLPop {
        key: String,
        timeout: Option<Duration>,
    },
}

#[derive(Debug, Clone)]
pub struct RedisValue {
    pub data: RedisData,
    pub timestamp: Instant,
    pub expiration: Option<Duration>,
}

impl RedisValue {
    pub fn new(data: RedisData, expiration: Option<Duration>) -> Self {
        Self {
            data,
            timestamp: Instant::now(),
            expiration,
        }
    }
}

#[derive(Debug, Clone)]
pub enum RedisData {
    String { data: Bytes },
    List { list: VecDeque<Bytes> },
}

#[derive(thiserror::Error, Debug)]
pub enum RespError {
    #[error("string contains \\r or \\n")]
    SimpleStringInvalidChar,
}

#[derive(Debug)]
pub enum RespElement {
    SimpleString { _val: String },
    BulkString { val: String },
    Integer { val: i64 },
}

impl Display for RespElement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RespElement::SimpleString { _val } => write!(f, "+{_val}\r\n"),
            RespElement::BulkString { val } => write!(f, "${}\r\n{}\r\n", val.len(), val),
            RespElement::Integer { val } => write!(f, ":{}\r\n", val),
        }
    }
}

pub fn resp_simple_string(input: String) -> Result<Bytes, RespError> {
    if input.chars().any(|c| c == '\r' || c == '\n') {
        return Err(RespError::SimpleStringInvalidChar);
    }

    Ok(format!("+{input}\r\n").into())
}

/// Returns the byte representation of a RESP bulk string.
/// If `input` is None, returns the null bulk string.
pub fn resp_bulk_string(input: Option<String>) -> Bytes {
    if let Some(input) = input {
        format!("${}\r\n{}\r\n", input.len(), input).into()
    } else {
        "$-1\r\n".into()
    }
}

pub fn resp_integer(input: i64) -> Bytes {
    format!(":{}\r\n", input).into()
}

pub fn resp_array(input: Vec<RespElement>) -> Bytes {
    format!("*{}\r\n{}", input.len(), {
        input
            .iter()
            .map(|element| element.to_string())
            .collect::<String>()
    })
    .into()
}

pub fn resp_null_array() -> Bytes {
    "*-1\r\n".to_string().into()
}
