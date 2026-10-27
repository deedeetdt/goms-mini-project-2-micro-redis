use redis_protocol::resp2::types::OwnedFrame;

pub fn execute(mut arguments: Vec<Vec<u8>>) -> OwnedFrame {
    // The protocol adapter guarantees at least one argument.
    if !arguments[0].eq_ignore_ascii_case(b"PING") {
        return OwnedFrame::Error("ERR unknown command".into());
    }

    match arguments.len() {
        1 => OwnedFrame::SimpleString(b"PONG".to_vec()),
        2 => {
            // With exactly two arguments, the last one is the PING message.
            // pop() transfers ownership of those bytes into the reply.
            let message = arguments
                .pop()
                .expect("this branch has exactly two arguments");
            OwnedFrame::BulkString(message)
        }
        _ => OwnedFrame::Error("ERR wrong number of arguments for 'ping' command".into()),
    }
}
