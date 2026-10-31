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
        (request(&[b"UNKNOWN", b"key"]), b"-ERR unknown command\r\n"),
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

async fn check_command(socket: &mut TcpStream, arguments: &[&[u8]], expected: &[u8]) {
    socket.write_all(&request(arguments)).await.unwrap();
    expect_reply(socket, expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn string_values_are_shared_overwritten_and_binary_safe() {
    let server = TestServer::start().await;
    let mut writer = server.connect().await;
    let mut reader = server.connect().await;
    check_command(&mut reader, &[b"GET", b"missing"], b"$-1\r\n").await;
    check_command(&mut writer, &[b"sEt", b"name", b"Alice"], b"+OK\r\n").await;
    // This GET starts after SET's reply, so it must see that completed write.
    check_command(&mut reader, &[b"gEt", b"name"], b"$5\r\nAlice\r\n").await;
    check_command(&mut writer, &[b"SET", b"name", b"Bob"], b"+OK\r\n").await;
    check_command(&mut reader, &[b"GET", b"name"], b"$3\r\nBob\r\n").await;
    check_command(
        &mut writer,
        &[b"SET", b"\x00\xff", b"\xff\x00\r\n"],
        b"+OK\r\n",
    )
    .await;
    check_command(
        &mut reader,
        &[b"GET", b"\x00\xff"],
        b"$4\r\n\xff\x00\r\n\r\n",
    )
    .await;
    check_command(&mut writer, &[b"SET", b"", b""], b"+OK\r\n").await;
    check_command(&mut reader, &[b"GET", b""], b"$0\r\n\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exists_counts_duplicate_keys_and_commands_reject_wrong_arity() {
    let server = TestServer::start().await;
    let mut socket = server.connect().await;
    check_command(&mut socket, &[b"SET", b"x", b"yes"], b"+OK\r\n").await;
    check_command(&mut socket, &[b"EXISTS", b"x", b"x", b"absent"], b":2\r\n").await;
    check_command(&mut socket, &[b"EXISTS", b"absent"], b":0\r\n").await;
    for (arguments, command) in [
        (vec![&b"GET"[..]], "get"),
        (vec![&b"GET"[..], b"x", b"extra"], "get"),
        (vec![&b"SET"[..], b"x"], "set"),
        (vec![&b"SET"[..], b"x", b"new", b"NX"], "set"),
        (vec![&b"EXISTS"[..]], "exists"),
    ] {
        let error = format!("-ERR wrong number of arguments for '{command}' command\r\n");
        check_command(&mut socket, &arguments, error.as_bytes()).await;
    }
    // Rejected SET options must not change the stored value.
    check_command(&mut socket, &[b"GET", b"x"], b"$3\r\nyes\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_sixteen_databases_are_isolated_and_reconnecting_resets_selection() {
    let server = TestServer::start().await;
    for index in 0..16 {
        let mut socket = server.connect().await;
        let database = index.to_string();
        check_command(&mut socket, &[b"SELECT", database.as_bytes()], b"+OK\r\n").await;
        check_command(&mut socket, &[b"GET", b"same-key"], b"$-1\r\n").await;
        check_command(
            &mut socket,
            &[b"SET", b"same-key", database.as_bytes()],
            b"+OK\r\n",
        )
        .await;
    }
    for index in 0..16 {
        let mut socket = server.connect().await;
        let database = index.to_string();
        check_command(&mut socket, &[b"SELECT", database.as_bytes()], b"+OK\r\n").await;
        let expected = format!("${}\r\n{database}\r\n", database.len());
        check_command(&mut socket, &[b"GET", b"same-key"], expected.as_bytes()).await;
    }
    let mut default_connection = server.connect().await;
    check_command(
        &mut default_connection,
        &[b"GET", b"same-key"],
        b"$1\r\n0\r\n",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn select_is_allowed_only_as_the_first_command_even_after_errors() {
    let server = TestServer::start().await;
    let late_error = b"-ERR SELECT is only allowed as the first command\r\n";
    let mut selected = server.connect().await;
    check_command(&mut selected, &[b"SELECT", b"1"], b"+OK\r\n").await;
    check_command(&mut selected, &[b"SELECT", b"2"], late_error).await;
    check_command(&mut selected, &[b"SET", b"selection", b"one"], b"+OK\r\n").await;
    let mut database_one = server.connect().await;
    check_command(&mut database_one, &[b"SELECT", b"1"], b"+OK\r\n").await;
    check_command(&mut database_one, &[b"GET", b"selection"], b"$3\r\none\r\n").await;
    for first_command in [vec![&b"PING"[..]], vec![&b"UNKNOWN"[..]]] {
        let mut socket = server.connect().await;
        let expected: &[u8] = if first_command[0] == b"PING" {
            b"+PONG\r\n"
        } else {
            b"-ERR unknown command\r\n"
        };
        check_command(&mut socket, &first_command, expected).await;
        check_command(&mut socket, &[b"SELECT", b"1"], late_error).await;
    }
    let mut invalid_first = server.connect().await;
    check_command(
        &mut invalid_first,
        &[b"SELECT", b"16"],
        b"-ERR DB index is out of range\r\n",
    )
    .await;
    check_command(&mut invalid_first, &[b"SELECT", b"1"], late_error).await;
    check_command(&mut invalid_first, &[b"GET", b"selection"], b"$-1\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_database_indexes_are_errors_and_keep_database_zero() {
    let server = TestServer::start().await;
    for value in [
        &b"-1"[..],
        b"16",
        b"hello",
        b"1.5",
        b"01",
        b"+1",
        b"-0",
        b" 1",
        b"1 ",
        b"",
        b"999999999999999999999999999999",
        b"\xff",
    ] {
        let mut socket = server.connect().await;
        let expected: &[u8] = if value == b"-1" || value == b"16" {
            b"-ERR DB index is out of range\r\n"
        } else {
            b"-ERR value is not an integer or out of range\r\n"
        };
        check_command(&mut socket, &[b"SELECT", value], expected).await;
        check_command(&mut socket, &[b"GET", b"missing"], b"$-1\r\n").await;
    }
    let mut socket = server.connect().await;
    check_command(
        &mut socket,
        &[b"SELECT"],
        b"-ERR wrong number of arguments for 'select' command\r\n",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_overwrites_return_complete_values() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    let server = TestServer::start().await;
    let mut setup = server.connect().await;
    let value_a = vec![b'a'; 32 * 1024];
    check_command(&mut setup, &[b"SET", b"shared", &value_a], b"+OK\r\n").await;
    let start = Arc::new(Barrier::new(8));
    let mut clients = JoinSet::new();
    for client in 0..8 {
        let mut socket = server.connect().await;
        let start = Arc::clone(&start);
        clients.spawn(async move {
            timeout(Duration::from_secs(3), start.wait()).await.unwrap();
            let value_a = vec![b'a'; 32 * 1024];
            let value_b = vec![b'b'; 32 * 1024];
            for round in 0..10 {
                if client < 4 {
                    let value = if (client + round) % 2 == 0 {
                        &value_a
                    } else {
                        &value_b
                    };
                    check_command(&mut socket, &[b"SET", b"shared", value], b"+OK\r\n").await;
                } else {
                    socket
                        .write_all(&request(&[b"GET", b"shared"]))
                        .await
                        .unwrap();
                    let header = b"$32768\r\n";
                    let mut reply = vec![0; header.len() + value_a.len() + 2];
                    timeout(Duration::from_secs(3), socket.read_exact(&mut reply))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(&reply[..header.len()], header);
                    let value = &reply[header.len()..reply.len() - 2];
                    assert!(
                        value == value_a || value == value_b,
                        "GET returned a torn value"
                    );
                    assert_eq!(&reply[reply.len() - 2..], b"\r\n");
                }
            }
        });
    }
    while let Some(result) = clients.join_next().await {
        result.unwrap();
    }
    check_command(&mut setup, &[b"SET", b"shared", b"finished"], b"+OK\r\n").await;
    let mut reader = server.connect().await;
    check_command(&mut reader, &[b"GET", b"shared"], b"$8\r\nfinished\r\n").await;
}
