mod common;

use common::{TestServer, check_command, expect_reply, request};
use tokio::io::AsyncWriteExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_lists_are_checked_in_argument_order_for_both_ends() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(&mut client, &[b"RPUSH", b"first", b"a", b"b"], b":2\r\n").await;
    check_command(&mut client, &[b"RPUSH", b"second", b"c", b"d"], b":2\r\n").await;
    check_command(
        &mut client,
        &[b"BLPOP", b"absent", b"second", b"first", b"0"],
        &request(&[b"second", b"c"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BRPOP", b"absent", b"first", b"second", b"0"],
        &request(&[b"first", b"b"]),
    )
    .await;
    // All five supplied keys are accepted, including a ready fifth key.
    check_command(
        &mut client,
        &[b"BRPOP", b"k1", b"k2", b"k3", b"k4", b"second", b"0"],
        &request(&[b"second", b"d"]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn type_errors_follow_key_order_without_consuming_later_lists() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(&mut client, &[b"SET", b"text", b"hello"], b"+OK\r\n").await;
    check_command(&mut client, &[b"RPUSH", b"jobs", b"a", b"b"], b":2\r\n").await;
    check_command(
        &mut client,
        &[b"BLPOP", b"missing", b"text", b"jobs", b"0"],
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    )
    .await;
    // Finding an item completes the search: a later string is not inspected.
    check_command(
        &mut client,
        &[b"BLPOP", b"jobs", b"text", b"0"],
        &request(&[b"jobs", b"a"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BLPOP", b"jobs", b"0"],
        &request(&[b"jobs", b"b"]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_on_five_keys_returns_the_key_that_receives_data() {
    let server = TestServer::start().await;
    let mut waiting = server.connect().await;
    waiting
        .write_all(&request(&[b"BRPOP", b"a", b"b", b"c", b"d", b"e", b"0"]))
        .await
        .unwrap();
    let mut producer = server.connect().await;
    check_command(&mut producer, &[b"RPUSH", b"e", b"task"], b":1\r\n").await;
    expect_reply(&mut waiting, &request(&[b"e", b"task"])).await;
    // Reusing this connection must not encounter a second reply from that wait.
    check_command(&mut producer, &[b"RPUSH", b"a", b"kept"], b":1\r\n").await;
    check_command(&mut waiting, &[b"PING"], b"+PONG\r\n").await;
    check_command(
        &mut producer,
        &[b"BLPOP", b"a", b"0"],
        &request(&[b"a", b"kept"]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_keys_and_timeout_do_not_leave_consumers_on_other_keys() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(
        &mut client,
        &[b"BLPOP", b"a", b"a", b"b", b"0.01"],
        b"*-1\r\n",
    )
    .await;
    check_command(&mut client, &[b"RPUSH", b"a", b"one", b"two"], b":2\r\n").await;
    check_command(&mut client, &[b"RPUSH", b"b", b"three"], b":1\r\n").await;
    for (key, value) in [
        (b"a".as_slice(), b"one".as_slice()),
        (b"a", b"two"),
        (b"b", b"three"),
    ] {
        check_command(
            &mut client,
            &[b"BLPOP", b"a", b"a", b"b", b"0"],
            &request(&[key, value]),
        )
        .await;
    }
    // Limit is five supplied keys, even if some are duplicates.
    check_command(
        &mut client,
        &[b"BLPOP", b"a", b"a", b"a", b"a", b"a", b"a", b"0"],
        b"-ERR blocking pops accept at most 5 keys\r\n",
    )
    .await;
    check_command(&mut client, &[b"PING"], b"+PONG\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_key_pops_preserve_binary_and_empty_key_names() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    check_command(&mut client, &[b"RPUSH", b"", b"empty-key"], b":1\r\n").await;
    check_command(&mut client, &[b"RPUSH", b"\xff\x00", b""], b":1\r\n").await;
    check_command(
        &mut client,
        &[b"BLPOP", b"missing", b"", b"\xff\x00", b"0"],
        &request(&[b"", b"empty-key"]),
    )
    .await;
    check_command(
        &mut client,
        &[b"BRPOP", b"missing", b"\xff\x00", b"0"],
        &request(&[b"\xff\x00", b""]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_key_wait_does_not_take_items_from_another_database() {
    let server = TestServer::start().await;
    let mut waiting = server.connect().await;
    check_command(&mut waiting, &[b"SELECT", b"15"], b"+OK\r\n").await;
    waiting
        .write_all(&request(&[b"BLPOP", b"a", b"b", b"0"]))
        .await
        .unwrap();
    let mut zero = server.connect().await;
    check_command(&mut zero, &[b"RPUSH", b"b", b"zero"], b":1\r\n").await;
    let mut selected = server.connect().await;
    check_command(&mut selected, &[b"SELECT", b"15"], b"+OK\r\n").await;
    check_command(&mut selected, &[b"RPUSH", b"b", b"fifteen"], b":1\r\n").await;
    expect_reply(&mut waiting, &request(&[b"b", b"fifteen"])).await;
    check_command(
        &mut zero,
        &[b"BLPOP", b"a", b"b", b"0"],
        &request(&[b"b", b"zero"]),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_underflow_is_an_error_and_the_connection_remains_usable() {
    let server = TestServer::start().await;
    let mut client = server.connect().await;
    for argument in [b"1e-400".as_slice(), b"1e-324", b"-1e-400"] {
        for command in [b"BLPOP".as_slice(), b"BRPOP"] {
            check_command(
                &mut client,
                &[command, b"a", b"b", argument],
                b"-ERR timeout must be a finite non-negative number of seconds\r\n",
            )
            .await;
        }
    }
    check_command(&mut client, &[b"PING"], b"+PONG\r\n").await;
    check_command(&mut client, &[b"BLPOP", b"a", b"b", b"5e-324"], b"*-1\r\n").await;
}
