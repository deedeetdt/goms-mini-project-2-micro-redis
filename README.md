# Micro-Redis

A single-machine, in-memory Redis-compatible service in Rust with Tokio.
Currently implemented: `PING`, `SELECT`, `SET`, `GET`, `EXISTS`, `LPUSH`, and
`RPUSH`. Blocking pops are still to come. This is not the full Redis server.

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

All databases belong to the server, so closing a client does not delete data.
Stopping the server loses all data; persistence is outside the assignment scope.

## Try the commands

Open an interactive client in another terminal:

```sh
redis-cli -2 -p 6380
```

On a freshly started server, enter the following commands on that connection:

```text
SELECT 1
OK
SET name Alice
OK
GET name
"Alice"
EXISTS name name missing
(integer) 2
SELECT 2
(error) ERR SELECT is only allowed as the first command
```

A second interactive client starts in database 0. `GET name` there returns
`(nil)`, because Alice was stored in database 1. You can also open a new client
and have it select database 1 automatically:

```sh
redis-cli -2 -p 6380 -n 1 GET name
# Alice (quoting depends on redis-cli's output mode)
redis-cli -2 -p 6380 PING
# PONG
redis-cli -2 -p 6380 PING hello
# hello
```

Each separate invocation of `redis-cli` opens a new connection. Commands typed
inside one interactive client share that client's connection and selection.

| Command | Behavior |
| --- | --- |
| `PING [message]` | Returns PONG, or echoes the exact message bytes |
| `SELECT index` | Selects database 0 through 15, only as the first command |
| `SET key value` | Creates or overwrites a string; options are unsupported |
| `GET key` | Returns a string, or a null bulk string for a missing key |
| `EXISTS key [key ...]` | Counts existing keys, including repeated occurrences |
| `LPUSH key value [value ...]` | Adds one or more values at the left end of a list |
| `RPUSH key value [value ...]` | Adds one or more values at the right end of a list |

Keys and string values are binary-safe and may be empty. Command names are
case-insensitive. Other commands return an unknown-command error. Wrong argument
counts return errors without changing stored values. GET on a list and pushes on
a string return WRONGTYPE. SET can replace a list with a string. Pushes return the
updated length. For example, `RPUSH jobs a b c` returns 3 and a subsequent
`LPUSH jobs d` returns 4. Removing/reading list items will be added with blocking
pop commands; GET continues to retrieve strings only.

### The assignment's SELECT restriction

The selected database belongs to one connection and defaults to 0. If `SELECT`
is used, it must be the very first command. Later attempts fail, including after
`PING`, an unknown command, a failed `SELECT`, or an earlier successful `SELECT`.
An invalid first `SELECT` leaves the connection in database 0. To choose another
database afterward, open a new connection. This startup-only restriction is
specific to the assignment; ordinary standalone Redis permits later selection.

The server expects RESP2 arrays of bulk strings; a bare `PING` line sent with
netcat is not a supported request format. No pipelining behavior is promised.

## Reading the code

Start with `src/main.rs` for startup, then `src/server.rs` for the connection
loop. `src/command.rs` contains each connection's session state, command
validation and dispatch. `src/store.rs` owns the shared databases and their locks. Its Value enum holds
either a string or a VecDeque list; each key has exactly one value type.
`src/protocol.rs` adapts the RESP2 library. `src/lib.rs` connects the modules and
exposes the server for integration tests in `tests/server.rs`.

```text
main: bind TCP listener
server: create one shared Store -> accept -> spawn connection tasks
connection: buffer bytes -> decode arguments -> execute using its Session
                                                |
                                       lock selected database
                                       read or update entries
                                       release lock
                                                |
                                      encode reply -> async write
```

`redis-protocol` handles wire decoding and encoding. The adapter checks request
shape and CRLF trailers, and copies arguments into owned byte vectors so they
remain valid when the receive buffer is drained. Incomplete requests stay in the
buffer until more bytes arrive. Malformed requests get a protocol error and
close that connection; command errors allow another request on the connection.

### Ownership and async

Every connection task owns its socket, receive buffer and `Session`. All tasks
share one `Store` through `Arc`: cloning that handle shares ownership without
copying the databases. Each database is a `HashMap` protected by its own standard
`Mutex`. Database operations are synchronous methods, keeping mutex guards out
of async network operations.

For `SET name Alice`, the handler moves the key and value out of the command
arguments into the selected database. Values use immutable, reference-counted
`Bytes`. For `GET name`, the store clones a small `Bytes` handle while locked,
then releases the lock. That reply keeps Alice alive even if another client
subsequently overwrites the key. The encoder copies the reply into the network
output buffer after the lock has been released.

When a network operation cannot progress, `.await` lets the task suspend so
Tokio can run other tasks. A `?` after a result returns early from the current
function if that operation failed.

## Linearizability and performance

A command must take effect at one point between its request and reply:

- `SELECT`: updating the connection's database index. Later commands on that
  connection run sequentially and cannot change that index.
- `SET`: inserting/replacing the entry while holding that database's mutex.
- `GET`: looking up the entry and retaining its immutable value while locked.
- `EXISTS`: all lookups occur under one lock, so the count describes a single
  database state. Duplicate keys are counted repeatedly.
- `LPUSH`/`RPUSH`: the entire batch is inserted while holding the database lock.
  VecDeque supports amortized O(1) insertions at either end.

The mutex orders commands sharing a database. A command completing before
another starts has already released its lock. Different databases are independent
and their operations can be interleaved without changing those results. Replies
can arrive in a different order for overlapping requests; a GET retains the
value it actually observed. PING is excluded from the assignment's linearizability
history, but still counts as the first command for the SELECT startup rule.

There is no mutex guard held across an `.await`. Different databases have separate
locks; commands using the same database still take turns. Hash-map lookups and
updates are expected O(1) with respect to the number of stored entries, and EXISTS
performs O(N) lookups for N supplied keys. Hashing, parsing and transmitting data
also cost time proportional to the bytes involved. GET retains its value using a
cheap reference-count increment rather than copying the whole value under lock.
This design has not been throughput- or latency-benchmarked.

The blocking-command linearizability argument will be added with those commands.

## Checks

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

Tests cover CLI arguments, fragmented/malformed requests, exact RESP2 reply bytes,
binary/empty keys and values, overwrite and missing-key behavior, duplicate EXISTS
keys, all 16 databases, connection-local selection and invalid/late SELECT errors.
Concurrency checks include independent database locks, retained GET snapshots,
a stalled client alongside an active client, cross-client reads after completed
writes, and concurrent overwrites/readers checking for torn values.

TCP tests use OS-assigned ports, bounded response waits, and a barrier to start
competing read/write clients. Tests provide regression evidence; they are not an
automatic exhaustive linearizability checker. Push and type-error tests live in `tests/pushes.rs`. Blocking commands and their
concurrency tests remain outside the currently implemented/tested scope.

TCP test connection and RESP2 assertion helpers are shared in `tests/common/mod.rs`.
