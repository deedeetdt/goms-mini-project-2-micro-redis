use bytes::Bytes;
use redis_protocol::resp2::types::BytesFrame;

use crate::store::{DATABASE_COUNT, Side, Store};

// Each connection owns its own Session. The Store is shared by all connections.
pub struct Session {
    database: usize,
    first_command: bool,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            database: 0,
            first_command: true,
        }
    }
}

impl Session {
    pub fn execute(&mut self, mut arguments: Vec<Vec<u8>>, store: &Store) -> BytesFrame {
        // Even a command error uses the first-command slot. PING counts too.
        let can_select = self.first_command;
        self.first_command = false;
        let name = &arguments[0];

        if name.eq_ignore_ascii_case(b"SELECT") {
            return self.select(&arguments, can_select);
        }
        if name.eq_ignore_ascii_case(b"PING") {
            return match arguments.len() {
                1 => BytesFrame::SimpleString(Bytes::from_static(b"PONG")),
                2 => {
                    let message = arguments.pop().expect("PING has two arguments");
                    BytesFrame::BulkString(Bytes::from(message))
                }
                _ => wrong_arity("ping"),
            };
        }
        if name.eq_ignore_ascii_case(b"SET") {
            if arguments.len() != 3 {
                return wrong_arity("set");
            }
            // Move the key and value out of the command; no payload cloning.
            let value = arguments.pop().expect("SET has three arguments");
            let key = arguments.pop().expect("SET still contains command and key");
            store.set(self.database, key, Bytes::from(value));
            return BytesFrame::SimpleString(Bytes::from_static(b"OK"));
        }
        if name.eq_ignore_ascii_case(b"GET") {
            if arguments.len() != 2 {
                return wrong_arity("get");
            }
            return match store.get(self.database, &arguments[1]) {
                Ok(Some(value)) => BytesFrame::BulkString(value),
                Ok(None) => BytesFrame::Null,
                Err(_) => wrong_type(),
            };
        }
        if name.eq_ignore_ascii_case(b"EXISTS") {
            if arguments.len() < 2 {
                return wrong_arity("exists");
            }
            return BytesFrame::Integer(store.exists(self.database, &arguments[1..]));
        }
        if name.eq_ignore_ascii_case(b"LPUSH") || name.eq_ignore_ascii_case(b"RPUSH") {
            let (side, command) = if name.eq_ignore_ascii_case(b"LPUSH") {
                (Side::Left, "lpush")
            } else {
                (Side::Right, "rpush")
            };
            if arguments.len() < 3 {
                return wrong_arity(command);
            }
            let mut parts = arguments.into_iter();
            parts.next(); // command name
            let key = Bytes::from(parts.next().expect("push has a key"));
            let values = parts.map(Bytes::from).collect();
            return match store.push(self.database, key, values, side) {
                Ok(length) => BytesFrame::Integer(length as i64),
                Err(_) => wrong_type(),
            };
        }
        BytesFrame::Error("ERR unknown command".into())
    }

    fn select(&mut self, arguments: &[Vec<u8>], can_select: bool) -> BytesFrame {
        if !can_select {
            return BytesFrame::Error("ERR SELECT is only allowed as the first command".into());
        }
        if arguments.len() != 2 {
            return wrong_arity("select");
        }
        let Ok(text) = std::str::from_utf8(&arguments[1]) else {
            return invalid_integer();
        };
        let Ok(index) = text.parse::<i64>() else {
            return invalid_integer();
        };
        // Redis integer arguments use canonical decimal notation (e.g. 1, not +1).
        if index.to_string() != text {
            return invalid_integer();
        }
        if index < 0 || index >= DATABASE_COUNT as i64 {
            return BytesFrame::Error("ERR DB index is out of range".into());
        }
        self.database = index as usize;
        BytesFrame::SimpleString(Bytes::from_static(b"OK"))
    }
}

fn wrong_arity(command: &str) -> BytesFrame {
    BytesFrame::Error(format!("ERR wrong number of arguments for '{command}' command").into())
}

fn invalid_integer() -> BytesFrame {
    BytesFrame::Error("ERR value is not an integer or out of range".into())
}

fn wrong_type() -> BytesFrame {
    BytesFrame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
}
