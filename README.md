# Micro-Redis

A single-machine, in-memory Redis-compatible service in Rust with Tokio.
Currently implemented: `PING`, `SELECT`, `SET`, `GET`, `EXISTS`, `LPUSH`, `RPUSH`,
and single-key `BLPOP`/`BRPOP`. Blocking pops on multiple keys are the next stage.
This is not the full Redis server.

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
| `LPUSH key value [value ...]` | Adds values at the left end of a list |
| `RPUSH key value [value ...]` | Adds values at the right end of a list |
| `BLPOP key timeout` | Removes from the left, waiting if the list is absent |
| `BRPOP key timeout` | Removes from the right, waiting if the list is absent |

Keys and string values are binary-safe and may be empty. Command names are
case-insensitive. Other commands return an unknown-command error. Wrong argument
counts return errors without changing stored values. Lists and strings share one
keyspace. GET on a list, or a push/pop on a string, returns WRONGTYPE. SET replaces
an existing list with a string. Removing the last list item deletes its key.

### Try a blocking pop with two clients

Open two new interactive clients, both using database 0. In client A:

```text
BLPOP jobs 0
```

It waits if `jobs` does not exist. In client B:

```text
RPUSH jobs task-1
(integer) 1
```

Client A then receives:

```text
1) "jobs"
2) "task-1"
```

In client B, `EXISTS jobs` now returns 0. `BLPOP jobs 0.25` waits for about a
quarter second and returns `(nil)` if no item arrives. Zero timeout waits
indefinitely; finite non-negative floating-point timeouts are accepted when
representable. Negative, non-finite, malformed and overflowing values return an
error. Scheduling and timer resolution affect when a timeout reply is observed.

For list order, `LPUSH jobs a b c` creates `[c, b, a]`; `BLPOP jobs 0` returns c,
and `BRPOP jobs 0` then returns a. A push replies with the list length after its
entire batch was added, before waiting pops are served.

At this stage a blocking pop accepts exactly one key. Multi-key calls return an
explicit unsupported-stage error; support for up to five keys is still required.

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
validation and dispatch. `src/store.rs` owns the shared databases, typed values,
FIFO waiting queues and locks. `src/blocking.rs` owns a waiting request's channel,
timeout and cancellation cleanup. `src/protocol.rs` adapts the RESP2 library. `src/lib.rs` connects the modules and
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
copying the databases. Each database has a `HashMap` of string/list values and a map of FIFO waiting
queues, protected by one standard `Mutex`. Lists use `VecDeque` for efficient
operations at either end. Database operations are synchronous methods, keeping
mutex guards out of async network operations.

For `SET name Alice`, the handler moves the key and value out of the command
arguments into the selected database. Values use immutable, reference-counted
`Bytes`. For `GET name`, the store clones a small `Bytes` handle while locked,
then releases the lock. That reply keeps Alice alive even if another client
subsequently overwrites the key. The encoder copies the reply into the network
output buffer after the lock has been released.

When a network operation cannot progress, `.await` lets the task suspend so
Tokio can run other tasks. A `?` after a result returns early from the current
function if that operation failed.

### How a blocking request waits

```text
BLPOP on an absent key
  lock DB -> check list -> register waiter -> unlock DB
                                                  |
                                  await one-shot channel or deadline
                                                  |
RPUSH -> lock same DB -> add all values -> serve oldest waiters -> unlock DB
                                                  |
                                  waiting connection encodes/writes reply
```

The empty check and registration happen under the same lock. A producer cannot
push between them and leave the consumer asleep despite available data. The
one-shot channel retains a result even if it arrives before the consumer awaits.
It sends either an owned immutable value or a timeout result; there is no key
polling loop and no extra task spawned per waiting request.

A `PendingPop` owns its registration. `Drop` removes any still-pending registration
if the client disconnects or its task is cancelled. The connection awaits both
its pop result and socket input; EOF ends the connection and drops the pending
wait. Sending another command while blocked is unsupported pipelining and closes
that connection. No mutex is held during these async waits.

A timeout removes the registration under the database lock. If a push already
claimed it, the timeout keeps the completed channel result instead of consuming a
second item or reporting a false timeout. Pushes also skip expired waiters whose
timers have not yet been polled. Cancelled waiters cannot consume future items.
An item already popped before a disconnect can be lost to that client: popping
is not an acknowledgement-based reliable-delivery protocol.

RESP2 distinguishes a missing GET (`$-1`, null bulk string) from a timed-out
blocking pop (`*-1`, null array). The protocol adapter encodes the latter explicitly
because the parser library's general Null frame represents a null bulk string.

## Linearizability and performance

A command must take effect at one point between its request and reply:

- `SELECT`: updating the connection's database index. Later commands on that
  connection run sequentially and cannot change that index.
- `SET`: inserting/replacing the entry while holding that database's mutex.
- `GET`: looking up the entry and retaining its immutable value while locked.
- `EXISTS`: all lookups occur under one lock, so the count describes a single
  database state. Duplicate keys are counted repeatedly.
- `LPUSH`/`RPUSH`: add the complete batch under the lock, before serving waiters.
- Immediate `BLPOP`/`BRPOP`: remove the selected item under the lock.
- Waiting pop: remove its FIFO registration and successfully send the removed
  value through its channel under the same lock. A failed send restores the item
  to its original end before another waiter is considered.
- Timeout: remove the registration without consuming data, or observe its expired
  deadline while holding that lock during a push. A prior successful delivery wins.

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

Deque end operations are amortized O(1). Pushes add N values in O(N), plus work
for waiters served or skipped. Each waiter is dequeued once. Successful waiting
pops do not scan the remaining queue during cleanup. Removing a cancelled or
timed-out registration scans that key's waiting queue (O(W) for W registrations);
this is a deliberate simple-bookkeeping tradeoff, not a constant-time claim.
Multi-key waiting and its linearizability argument remain for the next stage.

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
writes, and concurrent overwrites/readers checking for torn values. List tests cover both
ends, batch order, type errors, SET overwriting a list, empty-key removal, timeout
wire types, database isolation and producer progress while another client waits.

TCP tests use OS-assigned ports, bounded response waits, and a barrier to start
competing read/write clients. Unit tests use Tokio's paused clock to check timeout
races without wall-clock sleeps. They register waiters explicitly to test FIFO
order and delivery before awaiting. Disconnect/cancellation tests observe actual
registration before closing the socket or aborting its connection task. Shared
TCP helpers live in `tests/common/mod.rs`; store race tests live in
`src/store/tests.rs`.

Tests provide regression evidence; they are not an automatic exhaustive
linearizability checker. Multi-key blocking pops and final cross-stage auditing
remain outside the currently implemented/tested scope.
