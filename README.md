# Micro-Redis

A Rust/Tokio implementation of the Mini 2 Redis-compatible service. Work is
incremental: currently only the TCP/RESP2 connection layer and `PING [message]`
are implemented. Storage, database selection and list commands are still missing.

## Build and run

Install a current stable Rust toolchain with Cargo, and `redis-cli` for the
manual examples. Cargo downloads dependencies on the first build.

```sh
cargo build --locked
cargo run --locked -- --port 6380
```

The server prints `Listening on 127.0.0.1:6380`. Without `--port`, it uses `6379`.
It listens on loopback for local clients. `--help` prints usage. Stop it with
Ctrl-C. If a port is already in use, choose another port.

In a second terminal:

```sh
redis-cli -2 -p 6380 PING
# PONG
redis-cli -2 -p 6380 PING hello
# "hello" (quoting depends on redis-cli's output mode)
redis-cli -2 -p 6380 PING ""
# "" (an empty bulk string)
redis-cli -2 -p 6380 PING a b
# (error) ERR wrong number of arguments for 'ping' command
```

Use `redis-cli -2 -p 6380` without a command for an interactive session. Commands
other than `PING` return an unknown-command error at this stage. The server
expects RESP2 arrays of bulk strings; a bare `PING` line sent with netcat is not
a supported request format. No pipelining behavior is promised.

## Reading the code

Start with `src/main.rs` for startup, then `src/server.rs` for the connection
loop. `src/command.rs` defines command behavior, and `src/protocol.rs` adapts the
RESP2 library. `src/lib.rs` connects the modules and exposes the server for
integration tests in `tests/server.rs`.

For `PING hello`, follow this path:

1. `serve` accepts the socket and moves it into a new Tokio task.
2. `serve_connection` owns the socket and receive buffer. It lends both to
   `read_request` using `&mut`, an exclusive temporary borrow.
3. `decode_request` calls the parser library and copies each argument into an
   owned byte vector. Those arguments stay valid when the receive buffer is
   drained.
4. `execute` takes ownership of the arguments. For a two-argument `PING`, it
   removes the message vector with `pop()` and moves it into a bulk-string reply.
5. `encode_reply` borrows the reply and creates the response bytes. The connection
   owns those bytes while `write_all` borrows them until the write completes.

When a network operation cannot progress, `.await` lets the task suspend so
Tokio can run other tasks. The task keeps the values needed to resume. A `?`
after a result returns early from the current function if that operation failed.

## Current design

```text
main: arguments -> bind TCP listener
server: accept -> spawn one Tokio task owning each socket
connection: buffer bytes -> decode request -> execute command -> encode/write reply
```

`redis-protocol` handles RESP2 decoding and encoding; our adapter validates the
array-of-bulk-strings request shape and bulk-string CRLF trailers. TCP may split
a request across reads, so each connection retains its buffer until a complete
request arrives. A malformed request receives a protocol error and closes that
connection; command errors allow the next request on the same connection.

The Tokio runtime uses multiple worker threads. A task awaiting input yields to
the runtime, allowing other connections to progress. There is no shared database
state yet. `PING` is exempt from the assignment's linearizability requirement;
the storage and blocking-command linearizability argument will be documented
when those commands exist.

## Checks

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

Tests check CLI argument parsing, partial and malformed requests, binary and
empty messages, exact RESP2 reply bytes, sequential commands, connection error
isolation, a stalled client alongside an active client, and multiple clients.
Network tests bind OS-assigned ports and bound their response waits. They do not
yet verify storage commands or linearizability.
