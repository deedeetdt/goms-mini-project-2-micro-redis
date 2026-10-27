use std::io;

use redis_protocol::resp2::{
    decode::decode_range,
    encode::encode,
    types::{OwnedFrame, RangeFrame, Resp2Frame},
};

// None means a valid request may still arrive when more TCP bytes are read.
// The returned count tells the connection which bytes it can remove.
pub fn decode_request(buffer: &[u8]) -> io::Result<Option<(Vec<Vec<u8>>, usize)>> {
    let Some((frame, consumed)) = decode_range(buffer).map_err(io::Error::other)? else {
        return Ok(None);
    };

    let RangeFrame::Array(parts) = frame else {
        return Err(invalid_request());
    };
    if parts.is_empty() {
        return Err(invalid_request());
    }

    let mut arguments = Vec::with_capacity(parts.len());
    for part in parts {
        let RangeFrame::BulkString((start, end)) = part else {
            return Err(invalid_request());
        };
        // redis-protocol 6 consumes two trailer bytes without checking CRLF.
        if buffer.get(end..end + 2) != Some(b"\r\n") {
            return Err(invalid_request());
        }
        arguments.push(buffer[start..end].to_vec());
    }
    Ok(Some((arguments, consumed)))
}

pub fn encode_reply(reply: &OwnedFrame) -> io::Result<Vec<u8>> {
    let mut buffer = vec![0; reply.encode_len(false)];
    let written = encode(&mut buffer, reply, false).map_err(io::Error::other)?;
    buffer.truncate(written);
    Ok(buffer)
}

fn invalid_request() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "expected an array of bulk strings",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_request_needs_more_bytes() {
        let request = b"*1\r\n$4\r\nPING\r\n";
        for end in 0..request.len() {
            assert!(decode_request(&request[..end]).unwrap().is_none());
        }
        let (arguments, consumed) = decode_request(request).unwrap().unwrap();
        assert_eq!(arguments, vec![b"PING".to_vec()]);
        assert_eq!(consumed, request.len());
    }

    #[test]
    fn bulk_strings_preserve_binary_and_empty_arguments() {
        let request = b"*3\r\n$4\r\nPING\r\n$3\r\n\x00\xff\n\r\n$0\r\n\r\n";
        let (arguments, _) = decode_request(request).unwrap().unwrap();
        assert_eq!(arguments[1], b"\x00\xff\n");
        assert!(arguments[2].is_empty());
    }

    #[test]
    fn malformed_requests_are_errors() {
        for request in [
            &b"?oops\r\n"[..],
            b"*1\r\n$-2\r\n",
            b"*1\r\n$nope\r\n",
            b"*1\r\n$4\r\nPINGxx",
            b"*0\r\n",
            b"+PING\r\n",
            b"*1\r\n:1\r\n",
            b"*1\r\n$-1\r\n",
        ] {
            assert!(decode_request(request).is_err(), "accepted {request:?}");
        }
    }

    #[test]
    fn replies_use_correct_wire_types() {
        assert_eq!(
            encode_reply(&OwnedFrame::SimpleString(b"PONG".to_vec())).unwrap(),
            b"+PONG\r\n"
        );
        assert_eq!(
            encode_reply(&OwnedFrame::BulkString(vec![])).unwrap(),
            b"$0\r\n\r\n"
        );
    }
}
