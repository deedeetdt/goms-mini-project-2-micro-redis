use std::{net::SocketAddr, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

struct TestServer {
    address: SocketAddr,
    task: JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    async fn start() -> Self {
        // Port 0 asks the OS for an available port, avoiding test conflicts.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(micro_redis::server::serve(listener));
        Self { address, task }
    }

    async fn connect(&self) -> TcpStream {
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
async fn expect_reply(socket: &mut TcpStream, expected: &[u8]) {
    let mut received = vec![0; expected.len()];
    timeout(Duration::from_secs(3), socket.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, expected);
}

fn request(arguments: &[&[u8]]) -> Vec<u8> {
    let mut bytes = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        bytes.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        bytes.extend_from_slice(argument);
        bytes.extend_from_slice(b"\r\n");
    }
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_variants_and_command_errors_on_one_connection() {
    let server = TestServer::start().await;
    let mut socket = server.connect().await;
    let cases: Vec<(Vec<u8>, &[u8])> = vec![
        (request(&[b"PING"]), b"+PONG\r\n"),
        (request(&[b"pInG", b"hello"]), b"$5\r\nhello\r\n"),
        (request(&[b"PING", b""]), b"$0\r\n\r\n"),
        (
            request(&[b"PING", b"\x00\xff\r\n"]),
            b"$4\r\n\x00\xff\r\n\r\n",
        ),
        (
            request(&[b"PING", b"a", b"b"]),
            b"-ERR wrong number of arguments for 'ping' command\r\n",
        ),
        (request(&[b"GET", b"key"]), b"-ERR unknown command\r\n"),
        (request(&[b"PING"]), b"+PONG\r\n"),
    ];
    for (input, output) in cases {
        socket.write_all(&input).await.unwrap();
        expect_reply(&mut socket, output).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_request_does_not_stall_another_client() {
    let server = TestServer::start().await;
    let mut slow = server.connect().await;
    slow.write_all(b"*1\r\n$4\r\nPI").await.unwrap();

    let mut other = server.connect().await;
    other.write_all(&request(&[b"PING"])).await.unwrap();
    expect_reply(&mut other, b"+PONG\r\n").await;

    slow.write_all(b"NG\r\n").await.unwrap();
    expect_reply(&mut slow, b"+PONG\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_protocol_gets_an_error_then_connection_closes() {
    let server = TestServer::start().await;
    for input in [&b"?bad\r\n"[..], b"*1\r\n$4\r\nPINGxx", b"*1\r\n$-2\r\n"] {
        let mut socket = server.connect().await;
        socket.write_all(input).await.unwrap();
        expect_reply(&mut socket, b"-ERR protocol error\r\n").await;
        let mut byte = [0];
        let count = timeout(Duration::from_secs(3), socket.read(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 0);
    }

    let mut healthy = server.connect().await;
    healthy.write_all(&request(&[b"PING"])).await.unwrap();
    expect_reply(&mut healthy, b"+PONG\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_partial_request_does_not_stop_server() {
    let server = TestServer::start().await;
    let mut socket = server.connect().await;
    socket.write_all(b"*1\r\n$4\r\nPI").await.unwrap();
    socket.shutdown().await.unwrap();
    expect_reply(&mut socket, b"-ERR protocol error\r\n").await;
    drop(socket);

    let mut healthy = server.connect().await;
    healthy.write_all(&request(&[b"PING"])).await.unwrap();
    expect_reply(&mut healthy, b"+PONG\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiple_clients_receive_their_own_messages() {
    let server = TestServer::start().await;
    let mut clients = JoinSet::new();
    for number in 0..20 {
        let mut socket = server.connect().await;
        clients.spawn(async move {
            let message = format!("client-{number}");
            socket
                .write_all(&request(&[b"PING", message.as_bytes()]))
                .await
                .unwrap();
            let expected = format!("${}\r\n{message}\r\n", message.len());
            expect_reply(&mut socket, expected.as_bytes()).await;
        });
    }
    while let Some(result) = clients.join_next().await {
        result.unwrap();
    }
}
