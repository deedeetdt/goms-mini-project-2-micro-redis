use std::io;

use redis_protocol::resp2::types::OwnedFrame;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{command, protocol};

pub async fn serve(listener: TcpListener) -> io::Result<()> {
    loop {
        let (socket, address) = listener.accept().await?;
        // Each task owns its connection. Waiting for one client leaves others free.
        tokio::spawn(async move {
            if let Err(error) = serve_connection(socket).await {
                eprintln!("Connection {address} ended: {error}");
            }
        });
    }
}

async fn serve_connection(mut socket: TcpStream) -> io::Result<()> {
    let mut buffer = Vec::new();
    loop {
        let arguments = match read_request(&mut socket, &mut buffer).await {
            Ok(Some(arguments)) => arguments,
            Ok(None) => return Ok(()),
            Err(error) => {
                let reply = OwnedFrame::Error("ERR protocol error".into());
                socket.write_all(&protocol::encode_reply(&reply)?).await?;
                return Err(error);
            }
        };

        let reply = command::execute(arguments);
        socket.write_all(&protocol::encode_reply(&reply)?).await?;
    }
}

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
