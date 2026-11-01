mod common;

use common::{TestServer, check_command, expect_reply, request};
use tokio::io::AsyncWriteExt;

const WRONG_TYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushes_preserve_order_and_pops_remove_empty_list_keys() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(
        &mut client,
        &[b"RPUSH", b"jobs", b"a", b"b", b"c"],
        b":3\r\n",
    )
    .await;
    check_command(
        &mut client,
        &[b"BLPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"a"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BRPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"c"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BLPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"b"]),
    )
    .await;
    check_command(&mut client, &[b"EXISTS", b"jobs"], b":0\r\n").await;
    check_command(
        &mut client,
        &[b"LPUSH", b"jobs", b"a", b"b", b"c"],
        b":3\r\n",
    )
    .await;
    check_command(
        &mut client,
        &[b"BLPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"c"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BRPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"a"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BRPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"b"]),
    )
    .await;
    check_command(&mut client, &[b"EXISTS", b"jobs"], b":0\r\n").await;
    check_command(
        &mut client,
        &[b"RPUSH", b"\x00\xff", b"\xff\x00\r\n", b""],
        b":2\r\n",
    )
    .await;
    check_command(
        &mut client,
        &[b"BLPOP", b"\x00\xff", b"0"],
        &request(&[b"\x00\xff", b"\xff\x00\r\n"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BRPOP", b"\x00\xff", b"0"],
        &request(&[b"\x00\xff", b""]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_type_errors_do_not_mutate_values_and_set_overwrites_lists() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(&mut client, &[b"SET", b"text", b"hello"], b"+OK\r\n").await;
    for arguments in [
        vec![&b"LPUSH"[..], b"text", b"item"],
        vec![&b"RPUSH"[..], b"text", b"item"],
        vec![&b"BLPOP"[..], b"text", b"0"],
        vec![&b"BRPOP"[..], b"text", b"0"],
    ] {
        check_command(&mut client, &arguments, WRONG_TYPE).await;
    }
    check_command(&mut client, &[b"GET", b"text"], b"$5\r\nhello\r\n").await;
    check_command(&mut client, &[b"RPUSH", b"jobs", b"item"], b":1\r\n").await;
    check_command(&mut client, &[b"GET", b"jobs"], WRONG_TYPE).await;
    check_command(&mut client, &[b"EXISTS", b"jobs", b"jobs"], b":2\r\n").await;
    check_command(&mut client, &[b"SET", b"jobs", b"replaced"], b"+OK\r\n").await;
    check_command(&mut client, &[b"GET", b"jobs"], b"$8\r\nreplaced\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fractional_timeout_uses_null_array_and_does_not_consume_later_pushes() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(&mut client, &[b"BLPOP", b"jobs", b"0.02"], b"*-1\r\n").await;
    check_command(&mut client, &[b"PING"], b"+PONG\r\n").await;
    check_command(&mut client, &[b"RPUSH", b"jobs", b"later"], b":1\r\n").await;
    check_command(
        &mut client,
        &[b"BRPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"later"]),
    )
    .await;
    check_command(&mut client, &[b"BRPOP", b"jobs", b"0.01"], b"*-1\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_pop_leaves_other_clients_free_to_push() {
    let server = TestServer::start().await;
    let mut waiting = server.connect().await;
    waiting
        .write_all(&request(&[b"BLPOP", b"jobs", b"0"]))
        .await
        .unwrap();
    let mut producer = server.connect().await;
    check_command(&mut producer, &[b"PING"], b"+PONG\r\n").await;
    check_command(&mut producer, &[b"RPUSH", b"jobs", b"task-1"], b":1\r\n").await;
    expect_reply(&mut waiting, &request(&[b"jobs", b"task-1"])).await;
    check_command(&mut producer, &[b"EXISTS", b"jobs"], b":0\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiters_and_lists_are_isolated_between_databases() {
    let server = TestServer::start().await;
    let mut waiting = server.connect().await;
    check_command(&mut waiting, &[b"SELECT", b"1"], b"+OK\r\n").await;
    waiting
        .write_all(&request(&[b"BRPOP", b"jobs", b"0"]))
        .await
        .unwrap();
    let mut zero = server.connect().await;
    check_command(&mut zero, &[b"LPUSH", b"jobs", b"zero"], b":1\r\n").await;
    let mut one = server.connect().await;
    check_command(&mut one, &[b"SELECT", b"1"], b"+OK\r\n").await;
    check_command(&mut one, &[b"LPUSH", b"jobs", b"one"], b":1\r\n").await;
    expect_reply(&mut waiting, &request(&[b"jobs", b"one"])).await;
    check_command(
        &mut zero,
        &[b"BLPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"zero"]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_list_commands_return_errors() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    for arguments in [
        vec![&b"LPUSH"[..], b"jobs"],
        vec![&b"RPUSH"[..], b"jobs"],
        vec![&b"BLPOP"[..], b"jobs"],
        vec![&b"BRPOP"[..]],
    ] {
        let name = String::from_utf8_lossy(arguments[0]).to_lowercase();
        let expected = format!("-ERR wrong number of arguments for '{name}' command\r\n");
        check_command(&mut client, &arguments, expected.as_bytes()).await;
    }
    for value in [
        &b"-1"[..],
        b"nope",
        b"NaN",
        b"inf",
        b"1e400",
        b"1e300",
        b"\xff",
    ] {
        check_command(
            &mut client,
            &[b"BLPOP", b"jobs", value],
            b"-ERR timeout must be a finite non-negative number of seconds\r\n",
        )
        .await;
    }
    check_command(
        &mut client,
        &[
            b"BLPOP", b"one", b"two", b"three", b"four", b"five", b"six", b"0",
        ],
        b"-ERR blocking pops accept at most 5 keys\r\n",
    )
    .await;
    check_command(&mut client, &[b"EXISTS", b"jobs"], b":0\r\n").await;
}
