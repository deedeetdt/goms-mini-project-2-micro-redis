use std::{io, sync::Arc};

use redis_protocol::resp2::types::BytesFrame;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{command::Session, protocol, store::Store};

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

        // Store methods release their database lock before this synchronous call returns.
        let reply = session.execute(arguments, &store);
        let response_bytes = protocol::encode_reply(&reply)?;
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
