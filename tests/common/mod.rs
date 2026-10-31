use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::timeout,
};

pub struct TestServer {
    address: SocketAddr,
    task: JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    pub async fn start() -> Self {
        // Port 0 asks the OS for an available port, avoiding test conflicts.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(micro_redis::server::serve(listener));
        Self { address, task }
    }

    pub async fn connect(&self) -> TcpStream {
        timeout(Duration::from_secs(3), TcpStream::connect(self.address))
            .await
            .unwrap()
            .unwrap()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// Check exact wire bytes independently of the production encoder/decoder.
pub async fn expect_reply(socket: &mut TcpStream, expected: &[u8]) {
    let mut received = vec![0; expected.len()];
    timeout(Duration::from_secs(3), socket.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, expected);
}

pub fn request(arguments: &[&[u8]]) -> Vec<u8> {
    let mut bytes = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        bytes.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        bytes.extend_from_slice(argument);
        bytes.extend_from_slice(b"\r\n");
    }
    bytes
}

pub async fn check_command(socket: &mut TcpStream, arguments: &[&[u8]], expected: &[u8]) {
    socket.write_all(&request(arguments)).await.unwrap();
    expect_reply(socket, expected).await;
}
