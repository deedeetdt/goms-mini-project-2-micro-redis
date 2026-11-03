use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use redis_protocol::resp2::types::BytesFrame;
use tokio::time::Instant;

use crate::{
    blocking::PendingPop,
    store::{DATABASE_COUNT, PopAttempt, Side, Store},
};

pub enum Execution {
    Reply(BytesFrame),
    Blocked(PendingPop),
}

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
    pub fn execute(&mut self, arguments: Vec<Vec<u8>>, store: &Arc<Store>) -> Execution {
        // Even a command error uses the first-command slot. PING counts too.
        let can_select = self.first_command;
        self.first_command = false;
        if arguments[0].eq_ignore_ascii_case(b"BLPOP") {
            return self.begin_pop(arguments, store, Side::Left, "blpop");
        }
        if arguments[0].eq_ignore_ascii_case(b"BRPOP") {
            return self.begin_pop(arguments, store, Side::Right, "brpop");
        }
        Execution::Reply(self.execute_immediate(arguments, store, can_select))
    }

    fn execute_immediate(
        &mut self,
        mut arguments: Vec<Vec<u8>>,
        store: &Store,
        can_select: bool,
    ) -> BytesFrame {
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

    fn begin_pop(
        &self,
        mut arguments: Vec<Vec<u8>>,
        store: &Arc<Store>,
        side: Side,
        command: &str,
    ) -> Execution {
        if arguments.len() < 3 {
            return Execution::Reply(wrong_arity(command));
        }
        let key_count = arguments.len() - 2; // Exclude command name and timeout.
        if key_count > 5 {
            return Execution::Reply(BytesFrame::Error(
                "ERR blocking pops accept at most 5 keys".into(),
            ));
        }
        let timeout = arguments.pop().expect("pop has a timeout");
        let deadline = match parse_deadline(&timeout) {
            Ok(deadline) => deadline,
            Err(error) => return Execution::Reply(error),
        };
        let keys = arguments.into_iter().skip(1).map(Bytes::from).collect();
        match store.begin_pop(self.database, keys, side, deadline) {
            Ok(PopAttempt::Ready(popped)) => Execution::Reply(pop_reply(popped.key, popped.value)),
            Ok(PopAttempt::Waiting(pending)) => Execution::Blocked(pending),
            Err(_) => Execution::Reply(wrong_type()),
        }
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

pub fn pop_reply(key: Bytes, value: Bytes) -> BytesFrame {
    BytesFrame::Array(vec![
        BytesFrame::BulkString(key),
        BytesFrame::BulkString(value),
    ])
}

pub(crate) fn wrong_type() -> BytesFrame {
    BytesFrame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
}

fn parse_deadline(argument: &[u8]) -> Result<Option<Instant>, BytesFrame> {
    let invalid =
        || BytesFrame::Error("ERR timeout must be a finite non-negative number of seconds".into());
    let text = std::str::from_utf8(argument).map_err(|_| invalid())?;
    let seconds = text.parse::<f64>().map_err(|_| invalid())?;
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(invalid());
    }
    // Redis zero means wait indefinitely; a tiny positive timeout still expires.
    if seconds == 0.0 {
        // Parsing 1e-400 rounds to zero. A nonzero digit before the exponent
        // means underflow, not the literal zero that Redis uses for no deadline.
        let mantissa = text
            .split(['e', 'E'])
            .next()
            .expect("parsed number has digits");
        if mantissa.bytes().any(|digit| matches!(digit, b'1'..=b'9')) {
            return Err(invalid());
        }
        return Ok(None);
    }
    let duration = Duration::try_from_secs_f64(seconds).map_err(|_| invalid())?;
    let deadline = Instant::now().checked_add(duration).ok_or_else(invalid)?;
    Ok(Some(deadline))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn underflow_is_an_error_instead_of_an_indefinite_wait() {
        for argument in [b"1e-400".as_slice(), b"1e-324", b"-1e-400", b"-1e-324"] {
            assert!(parse_deadline(argument).is_err(), "accepted {argument:?}");
        }
    }

    #[test]
    fn exact_zero_allows_signs_and_exponent_notation() {
        for argument in [
            b"0".as_slice(),
            b"+0",
            b"-0",
            b"0.000",
            b"0e-400",
            b"-0.00e9",
        ] {
            assert!(
                matches!(parse_deadline(argument), Ok(None)),
                "rejected {argument:?}"
            );
        }
    }

    #[tokio::test]
    async fn tiny_representable_positive_timeout_is_finite() {
        for argument in [b"5e-324".as_slice(), b"1e-12"] {
            assert!(
                matches!(parse_deadline(argument), Ok(Some(_))),
                "made {argument:?} indefinite"
            );
        }
    }
}
