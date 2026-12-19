# ReplicaDB

A C++17 in-memory key-value server with asynchronous primary–replica replication.
If a replica disconnects during a match, the primary keeps accepting writes.
When the replica returns, it requests the changes it missed. If those changes
have expired, it replaces its state with a snapshot.

## Reproduce the outage

Requires a C++17 compiler, Make and Python 3.9+ on macOS or Linux. No third-party
libraries or running Redis instance are needed.

```sh
make demo        # Three processes, one outage, 10,000 missed writes
make test        # Include edge cases and protocol faults
make test-tcp    # Run outage and boundary tests over loopback TCP
make bench       # Compare replay and snapshot recovery
```

The demo launches a primary and two replicas using local socket pairs.
It writes one key, disconnects one replica, deletes the key and inserts 9,999
player records. The other replica must stay current. After reconnecting, the
test checks both ACKs, every key and value, the deletion and the replay count.

## Try it over TCP

Build with `make`, then run each command in its own terminal.

```sh
./replicadb --port 7400 --backlog 16384
./replicadb --port 7401 --replica-of 7400
./replicadb --port 7402 --replica-of 7400
```

Run `nc 127.0.0.1 7400` and enter `SET player:42 900`. In another terminal,
run `nc 127.0.0.1 7402` and enter `GET player:42`. Try `PAUSE` on port 7402,
change the score on port 7400, then check the old score on 7402. Enter
`RESUME` on 7402 and check `INFO` followed by `GET player:42` again.

| Command | Response |
| --- | --- |
| PING | PONG |
| SET key value | OK on the primary |
| DEL key | 1 for deleted, 0 for missing |
| GET key | VALUE followed by the value, or NIL |
| SIZE | Number of keys |
| INFO | Epoch, sequence number, key count and sync counters |
| PAUSE / RESUME | Disconnect or reconnect a replica for a controlled outage |

Commands use uppercase names, space-separated printable ASCII tokens and LF
line endings. Keys and values cannot contain spaces. Frames over 4,096 bytes
close the connection. The protocol is custom and does not support redis-cli.

## Replication design

1. **Order writes.** A single poll loop applies each valid SET or DEL, including
   a deletion of a missing key. It assigns a sequence number, appends the mutation
   to a circular buffer and queues it for connected replicas. The client gets a
   reply without waiting for replica acknowledgements.
2. **Select recovery.** A replica sends its last primary epoch and applied
   sequence. If the epoch matches and the gap fits in the ring, the primary
   streams the missing operations in order. A gap equal to the capacity fits.
   A larger gap, a new primary epoch or a new replica triggers a full snapshot.
3. **Preserve ordering.** The primary serializes the snapshot or replay at one
   sequence boundary, then sends subsequent writes behind it. The replica
   builds a snapshot in a separate map and swaps it in only after validating
   the row count and end marker. A broken snapshot leaves the old view intact.
   Incremental operations become visible individually. A sequence gap closes
   the stream and forces a fresh handshake from the last applied position.
4. **Track progress.** The primary reports the maximum difference between its
   head and the latest ACK from each connected replica, in operations.
   Check the replica count too. Disconnected replicas do not contribute to
   max_lag. A live replica has finished bootstrap but reads may still lag.

The default backlog retains 16,384 operations. A dropped connection retries
after 200 ms. Explicit RESUME skips this backoff. In tests, --client-fd and
--upstream-fd supply preconnected streams to the same framing and replication
code. TCP tests additionally exercise bind, accept and nonblocking connect.

## Recovery benchmark

Each trial starts three fresh processes and preloads 50,000 keys. One replica
disconnects while the primary overwrites existing values. The ring holds
exactly the missed count for replay, or one fewer for snapshot recovery.
The timer starts at RESUME and ends when the primary reports two connected
replicas at zero ACK lag. Each trial then verifies all 50,000 values on the
recovered replica outside the timed interval. The harness alternates method order.

Local sample on Apple Silicon, macOS, Apple Clang 17, -O2, Unix socket pairs.
Each row shows five trials in milliseconds. Measurements include client polling
at roughly 1 ms intervals, reconnect and ACK processing. They exclude network
latency between machines and automatic reconnect backoff.

| Missed writes | Method | Median (ms) | Trials (ms) |
| ---: | --- | ---: | --- |
| 1,000 | Replay | 1.35 | 1.44, 1.34, 1.35, 1.34, 1.35 |
| 1,000 | Full | 41.58 | 41.58, 41.09, 40.88, 42.20, 42.17 |
| 10,000 | Replay | 10.82 | 10.82, 11.70, 10.94, 10.54, 9.40 |
| 10,000 | Full | 44.16 | 40.84, 41.98, 47.94, 63.46, 44.16 |

For a loopback comparison, run `python3 bench/recovery.py --tcp --runs 5`
after building. Local timing varies by system and load.

## Scope and tradeoffs

- In-memory only. A primary restart loses its state and creates a new epoch.
  Reconnecting replicas adopt that new state, even if empty. There is no
  persistence, automatic promotion, quorum or guarantee against lost writes.
- Replica reads can be stale, including during disconnection. There is no
  heartbeat for detecting silent network stalls.
- Serializing a snapshot blocks the event loop and costs memory proportional
  to the data size per syncing peer. Live output is capped at 4 MiB per
  connection, after which the server drops the slow reader. The store has no eviction policy.
- Local experiments only. The listener binds to IPv4 loopback. Local clients
  are trusted and there is no authentication or encryption.

## Origin and source map

The [Build Your Own X](https://github.com/codecrafters-io/build-your-own-x#build-your-own-database)
listing for James Smith’s [Build Your Own Redis with C/C++](https://build-your-own.org/redis/)
inspired the TCP event loop and key-value server. This project independently
implements that subset using a standard hash map and a line protocol. It
does not import the tutorial source or implement its sorted sets and TTL system.

- `src/store.hpp` and `src/transport.hpp` implement the data store and socket loop.
- `src/replication.hpp` adds the ring, recovery protocol, ACK tracking and replica state machine.
- `src/main.cpp` configures each process.
- `tests/integration.py` launches real processes and injects failures.
- `bench/recovery.py` compares both recovery paths.
