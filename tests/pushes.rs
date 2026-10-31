mod common;

use common::{TestServer, check_command};

const WRONG_TYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushes_return_updated_lengths_and_set_can_replace_a_list() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(
        &mut client,
        &[b"RPUSH", b"jobs", b"a", b"b", b"c"],
        b":3\r\n",
    )
    .await;
    check_command(&mut client, &[b"LPUSH", b"jobs", b"d"], b":4\r\n").await;
    check_command(&mut client, &[b"EXISTS", b"jobs", b"jobs"], b":2\r\n").await;
    check_command(&mut client, &[b"GET", b"jobs"], WRONG_TYPE).await;
    check_command(&mut client, &[b"SET", b"jobs", b"replaced"], b"+OK\r\n").await;
    check_command(&mut client, &[b"GET", b"jobs"], b"$8\r\nreplaced\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_type_and_arity_errors_preserve_existing_string_values() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(&mut client, &[b"SET", b"text", b"hello"], b"+OK\r\n").await;
    check_command(&mut client, &[b"LPUSH", b"text", b"item"], WRONG_TYPE).await;
    check_command(&mut client, &[b"RPUSH", b"text", b"item"], WRONG_TYPE).await;
    check_command(
        &mut client,
        &[b"LPUSH", b"text"],
        b"-ERR wrong number of arguments for 'lpush' command\r\n",
    )
    .await;
    check_command(
        &mut client,
        &[b"RPUSH", b"text"],
        b"-ERR wrong number of arguments for 'rpush' command\r\n",
    )
    .await;
    check_command(&mut client, &[b"GET", b"text"], b"$5\r\nhello\r\n").await;
}
