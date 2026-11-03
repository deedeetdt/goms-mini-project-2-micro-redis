use std::{io, sync::Arc};

use redis_protocol::resp2::types::BytesFrame;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{
    command::{Execution, Session, pop_reply, wrong_type},
    protocol,
    store::Store,
};

pub async fn serve(listener: TcpListener) -> io::Result<()> {
    let store = Arc::new(Store::default());
    loop {
        let (socket, address) = listener.accept().await?;
        // Arc::clone shares ownership of the same store, without copying databases.
        let store = Arc::clone(&store);
        // `move` transfers the socket into the task, then into serve_connection.
        // Each task can wait for its client while Tokio runs other tasks.
        tokio::spawn(async move {
            if let Err(error) = serve_connection(socket, store).await {
                eprintln!("Connection {address} ended: {error}");
            }
        });
    }
}

async fn serve_connection(mut socket: TcpStream, store: Arc<Store>) -> io::Result<()> {
    let mut buffer = Vec::new();
    let mut session = Session::default();
    loop {
        let arguments = match read_request(&mut socket, &mut buffer).await {
            Ok(Some(arguments)) => arguments,
            Ok(None) => return Ok(()),
            Err(error) => {
                let reply = BytesFrame::Error("ERR protocol error".into());
                let response_bytes = protocol::encode_reply(&reply)?;
                socket.write_all(&response_bytes).await?;
                return Err(error);
            }
        };

        // Store methods release their lock before execute returns, even when
        // the result registers a waiting pop instead of producing a reply.
        let response_bytes = match session.execute(arguments, &store) {
            Execution::Reply(reply) => protocol::encode_reply(&reply)?,
            Execution::Blocked(pending) => {
                if !buffer.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "pipelining while blocked is unsupported",
                    ));
                }
                let mut extra_byte = [0];
                let value = tokio::select! {
                    value = pending.wait() => value,
                    received = socket.read(&mut extra_byte) => {
                        // Dropping the losing wait future unregisters this pop.
                        if received? == 0 { return Ok(()); }
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "pipelining while blocked is unsupported"));
                    }
                };
                match value {
                    Ok(Some(popped)) => {
                        protocol::encode_reply(&pop_reply(popped.key, popped.value))?
                    }
                    Ok(None) => protocol::encode_null_array(),
                    Err(_) => protocol::encode_reply(&wrong_type())?,
                }
            }
        };
        // This task owns the bytes while write_all borrows them across .await.
        socket.write_all(&response_bytes).await?;
    }
}

// Borrows the connection's socket and byte buffer without taking ownership.
// Ok(Some(arguments)): a complete command, with each argument owning its bytes.
// Ok(None): the client closed the connection without leaving a partial command.
// Err(error): reading failed, or the client sent a malformed/incomplete command.
async fn read_request(
    socket: &mut TcpStream,
    buffer: &mut Vec<u8>,
) -> io::Result<Option<Vec<Vec<u8>>>> {
    let mut chunk = [0; 4096];
    loop {
        if let Some((arguments, consumed)) = protocol::decode_request(buffer)? {
            buffer.drain(..consumed);
            return Ok(Some(arguments));
        }

        // If no bytes are ready, .await suspends this task until it can read.
        let count = socket.read(&mut chunk).await?;
        if count == 0 {
            return if buffer.is_empty() {
                Ok(None)
            } else {
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "incomplete request",
                ))
            };
        }
        buffer.extend_from_slice(&chunk[..count]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{PopAttempt, Side};
    use bytes::Bytes;
    use std::time::Duration;
    use tokio::{task::JoinHandle, time::timeout};

    async fn waiting_connection() -> (Arc<Store>, TcpStream, JoinHandle<io::Result<()>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let store = Arc::new(Store::default());
        let task = tokio::spawn(serve_connection(socket, Arc::clone(&store)));
        client
            .write_all(b"*7\r\n$5\r\nBLPOP\r\n$4\r\njobs\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\n0\r\n")
            .await
            .unwrap();
        // Observe registration, rather than relying on a sleep to guess ordering.
        timeout(Duration::from_secs(3), async {
            while [b"jobs".as_slice(), b"a", b"b", b"c", b"d"]
                .iter()
                .any(|key| store.waiter_count(0, key) != 1)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        (store, client, task)
    }

    #[tokio::test]
    async fn disconnect_unregisters_a_blocked_client_before_later_pushes() {
        let (store, client, task) = waiting_connection().await;
        drop(client);
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        for key in [b"jobs".as_slice(), b"a", b"b", b"c", b"d"] {
            assert_eq!(store.waiter_count(0, key), 0);
        }
        store
            .push(
                0,
                Bytes::from_static(b"jobs"),
                vec![Bytes::from_static(b"kept")],
                Side::Right,
            )
            .unwrap();
        match store
            .begin_pop(0, vec![Bytes::from_static(b"jobs")], Side::Left, None)
            .unwrap()
        {
            PopAttempt::Ready(popped) => assert_eq!(popped.value.as_ref(), b"kept"),
            PopAttempt::Waiting(_) => panic!("disconnected client consumed a later item"),
        }
    }

    #[tokio::test]
    async fn blocked_type_error_reaches_client_without_consuming_later_data() {
        let (store, mut client, task) = waiting_connection().await;
        // waiting_connection observes registration on jobs,a,b,c,d first.
        store.set(0, b"jobs".to_vec(), Bytes::from_static(b"text"));
        store
            .push(
                0,
                Bytes::from_static(b"d"),
                vec![Bytes::from_static(b"kept")],
                Side::Right,
            )
            .unwrap();
        let expected = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        let mut response = vec![0; expected.len()];
        timeout(Duration::from_secs(3), client.read_exact(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response, expected);
        client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
        let mut pong = [0; 7];
        timeout(Duration::from_secs(3), client.read_exact(&mut pong))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&pong, b"+PONG\r\n");
        assert_eq!(store.exists(0, &[b"d".to_vec()]), 1);
        for key in [b"jobs".as_slice(), b"a", b"b", b"c", b"d"] {
            assert_eq!(store.waiter_count(0, key), 0);
        }
        drop(client);
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn aborting_a_connection_task_unregisters_its_waiter() {
        let (store, _client, task) = waiting_connection().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        for key in [b"jobs".as_slice(), b"a", b"b", b"c", b"d"] {
            assert_eq!(store.waiter_count(0, key), 0);
        }
    }
}
