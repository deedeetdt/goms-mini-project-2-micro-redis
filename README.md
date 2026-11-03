# Micro-Redis

A single-machine, in-memory Redis-compatible service in Rust with Tokio.
Currently implemented: `PING`, `SELECT`, `SET`, `GET`, `EXISTS`, `LPUSH`, `RPUSH`,
and `BLPOP`/`BRPOP` with one through five keys.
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

For a client on another computer, explicitly select the server computer's LAN
IPv4 address with `--host`. For example, replace `192.168.1.10` below with its
actual address:

```sh
cargo run --locked -- --host 192.168.1.10 --port 6380
```

The other computer connects to that same address and port:

```sh
redis-cli -2 -h 192.168.1.10 -p 6380 PING
```

Expected: `PONG`. The network must allow connections between the computers.
The default remains local-only. `--host` selects one address; `0.0.0.0` is
unsupported. This service has no authentication, so use a trusted local network.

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
| `BLPOP key [key ...] timeout` | Removes from the left of the first available list; waits if all are absent (max 5 keys) |
| `BRPOP key [key ...] timeout` | Same key selection, removing from the right (max 5 keys) |

Keys and string values are binary-safe and may be empty. Command names are
case-insensitive. Other commands return an unknown-command error. Wrong argument
counts return errors without changing stored values. Lists and strings share one
keyspace. GET on a list, or a push on a string, returns WRONGTYPE. Pops check
keys from left to right: an encountered string returns WRONGTYPE, while an
earlier ready list completes the pop without inspecting later keys. SET replaces
an existing list with a string. Removing the last list item deletes its key.
A waiting pop repeats that ordered key/type check when a push wakes it. If an
earlier watched key has become a string, it returns WRONGTYPE and leaves the
pushed item available. A ready list before a later string still supplies its item.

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
error. A nonzero number too small to represent, such as `1e-400`, also returns
an error; it must not accidentally become an infinite wait. Exact zero forms
such as `0`, `-0` and `0e-400` still mean wait indefinitely. Scheduling and timer
resolution affect when a timeout reply is observed.

For list order, `LPUSH jobs a b c` creates `[c, b, a]`; `BLPOP jobs 0` returns c,
and `BRPOP jobs 0` then returns a. A push replies with the list length after its
entire batch was added, before waiting pops are served.

### Wait on several lists

In client A, with both keys absent:

```text
BLPOP urgent normal 0
```

In client B, run `RPUSH normal task-2`. A receives `[normal, task-2]`. That
request is now finished: a later push to `urgent` stays available for a new pop.

If both lists already have items, `BLPOP urgent normal 0` chooses `urgent`,
because keys are checked in argument order. `BRPOP` uses that same key order,
but removes the rightmost item from the selected list. If every list is absent,
whichever push first claims the waiting request supplies its single result.

One call accepts one through five supplied keys. Repeating a key counts toward
that limit but registers the request only once on that key. Six keys return an
error. Timeout, disconnect and successful delivery remove all registrations.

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
shared waiting-request records and locks. `src/store/waiters.rs` keeps indexed
FIFO links and request records. `src/blocking.rs`
owns a waiting request's channel, timeout and cancellation cleanup.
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
copying the databases. Each database has a `HashMap` of string/list values,
a map of FIFO waiting queues, and a map of request IDs to waiting requests,
all protected by one standard `Mutex`. Lists use `VecDeque` for efficient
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
BLPOP urgent normal 0, with both keys absent
  lock DB -> check keys in order -> register one request on both -> unlock DB
                                                  |
                                  await one-shot channel or deadline
                                                  |
RPUSH -> lock same DB -> add all values -> serve oldest waiters -> unlock DB
                                                  |
                                  waiting connection encodes/writes reply
```

All key checks and registrations happen under the same lock. A producer cannot
push between them and leave the consumer asleep despite available data. The
one-shot channel retains a result even if it arrives before the consumer awaits.
The channel carries an owned `Popped { key, value }`, a timeout, or a type error.
There is no key polling loop and no extra task spawned per waiting request.

Each key's FIFO queue stores its first and last request IDs. A separate map
owns each waiting request once, including its requested end, deadline and
one-shot sender. Each watched key has a link recording the previous and next
request IDs on that key. For example:

```text
urgent queue: [42, ...]  ──┐
                          ├── request 42: keys [urgent, normal], one sender
normal queue: [42, ...]  ──┘
```

A push claims the oldest request record and removes its links from every
watched queue, all under the database lock. For a link `10 -> 42 -> 73`, removing
42 connects 10 directly to 73. It updates the queue's ends when needed and removes
an empty queue. It does not search through the other waiting clients.
It rechecks the watched keys in their original order, then sends the selected
key/value or a type error. An error consumes no item. Another producer must
acquire the same lock and cannot find that request a second time. Removing an ID preserves the FIFO
order of the remaining clients. Duplicate keys do not create duplicate entries.

A `PendingPop` owns the receiver and the responsibility to cancel its request ID.
It does not own another sender or copy the request's data. `Drop` removes every
still-pending registration if the client disconnects or its task is cancelled.
The connection awaits both its pop result and socket input; EOF ends the
connection and drops the pending wait. Sending another command while blocked is unsupported pipelining and closes
that connection. No mutex is held during these async waits.

A timeout removes the shared request and all key registrations under the
database lock. If a push already claimed it, the timeout keeps the completed
channel result instead of consuming a second item or reporting a false timeout.
Pushes also skip expired waiters whose timers have not yet been polled. Cancelled waiters cannot consume future items.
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
- Immediate `BLPOP`/`BRPOP`: check keys in order and remove the first available
  item under one lock. No other command can change a key during that search.
- Waiting pop: claim its shared request, remove all its registrations, recheck
  watched keys in argument order, and send an item or type error under the same lock.
  A failed send restores the item to its original end before another waiter is
  considered.
- Timeout: remove the registration without consuming data, or observe its expired
  deadline while holding that lock during a push. A prior completed reply wins.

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

Deque end operations are amortized O(1). Immediate blocking pops inspect up to K
keys in O(K) expected map lookups, with K capped at five. Duplicate-key removal
uses a small O(K²) comparison pass when registering, with the same five-key cap.

Waiter removal looks up the request once and visits its K watched keys. For each
key it updates at most two known neighbors by request ID. Finding that key's link
inside a neighbor checks at most five entries, because every request has the
same five-key cap. With this fixed cap, removal uses expected O(K) bookkeeping
independent of the number of waiting clients. No FIFO scan or stale registration
is left behind. This uses safe Rust and no additional dependency.

Pushes add N values in O(N), plus bounded key-link bookkeeping for each waiting
request served or skipped. For R such requests, state processing is expected
O(N + R*K) with K at most five. Serving blocked clients is additional work beyond
inserting list elements; each completed request is claimed once. A waking request
also rechecks up to K watched keys; it does not scan unrelated clients. Timeout and
cancellation also use indexed removal. Allocation, hashing payload bytes and
network copies have their usual separate costs.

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
Multi-key tests cover argument order, five-key limits, duplicate/binary/empty keys,
ordered type errors, overlapping FIFO waits and removal of all registrations.
Regression cases cover key types changing while blocked, preserving pushed items
on error, subsequent FIFO delivery, delayed error replies and timeout/error races.
Indexed-queue tests check head/middle/tail removal, bidirectional links and
mixed cancellation/delivery against a simple FIFO model. Timeout parsing tests
separate numeric underflow, exact zero and tiny representable positive values.
A two-producer race checks that one request receives one item and the other item
remains available; either producer is allowed to win.

TCP tests use OS-assigned ports, bounded response waits, and a barrier to start
competing read/write clients. Unit tests use Tokio's paused clock to check timeout
races without wall-clock sleeps. They register waiters explicitly to test FIFO
order and delivery before awaiting. Disconnect/cancellation tests observe actual
registration before closing the socket or aborting its connection task. Shared
TCP helpers live in `tests/common/mod.rs`; store race tests live in
`src/store/tests.rs`; queue-link tests live in `src/store/waiters/tests.rs`.

Tests provide regression evidence; they are not an automatic exhaustive
linearizability checker. Use the manual examples above to rehearse the live demo.
