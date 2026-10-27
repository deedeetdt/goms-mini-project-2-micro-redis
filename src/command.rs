use redis_protocol::resp2::types::OwnedFrame;

pub fn execute(arguments: Vec<Vec<u8>>) -> OwnedFrame {
    // The protocol adapter guarantees at least one argument.
    if !arguments[0].eq_ignore_ascii_case(b"PING") {
        return OwnedFrame::Error("ERR unknown command".into());
    }

    match arguments.len() {
        1 => OwnedFrame::SimpleString(b"PONG".to_vec()),
        2 => {
            // Move the message bytes into the reply rather than copying them.
            let message = arguments.into_iter().nth(1).unwrap();
            OwnedFrame::BulkString(message)
        }
        _ => OwnedFrame::Error("ERR wrong number of arguments for 'ping' command".into()),
    }
}
