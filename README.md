# Distributed Pub/Sub System

A high-performance, distributed Publish-Subscribe system built from scratch using **C++** and **ZeroMQ**. This project demonstrates advanced distributed systems concepts including load balancing, fault tolerance, caching, and disk persistence.

## Key Features

1. **Gateway routing:** Each topic goes to one broker, picked with **rendezvous (highest-random-weight) hashing** over the live brokers (`gateway/routing.hpp`). If a broker dies, its topics spread over all survivors; adding a broker moves only about 1/N of the topics.
2. **Fault Tolerance:** Brokers register in **etcd** with a 2 s lease (liveness: the process is up); every gateway reads the same live set from etcd. Each gateway also sends brokers a `PING` through the normal request path every 200 ms (readiness: the request thread can serve). A broker that doesn't answer within 600 ms (3 intervals) is routed around, even if its lease is alive. It gets traffic again only after 3 on-time answers in a row (hysteresis), so a flapping broker doesn't drag its topics back and forth. A broker that can't reach the DB answers `PONG;n;NODB` and is routed around the same way.
3. **Several gateways:** Run as many gateways as you like. The client fails over between them (timeout + retry on the next gateway).
4. **Idempotent publishes:** Each publish carries a producer ID and sequence number, so the DB stores a retried publish only once.
    * **Durable producers** (`client --state FILE`): the producer ID, the next sequence number and the message being sent (a one-entry outbox, written before sending) are kept in FILE. If the client crashes mid-publish, the next run with the same file registers with the DB, learns the last stored sequence number, and resends the outbox message only if it wasn't stored: exactly once across crashes. Each start gets a new **epoch**; publishes from an older instance of the same producer (a frozen "zombie", or a request stuck in a broker) are refused (`ERR;Fenced`). A lock file stops two clients on one machine from using the same FILE. Without `--state`, every run is a new producer (retries within a run are still deduplicated).
5. **Caching:**
    * **Shared cache** (`cache_node`): one cache between all brokers and the DB, holding each topic's latest ID and message with a TTL (5 s). Only the DB writes it, and it does so *before* acking a publish, so a client that publishes and then reads `latest` sees its own write. It only accepts increasing IDs, so a late, out-of-order write can't replace a newer value. Brokers read it first and ask the DB on a miss (the DB then refills it). If the cache is down, everything goes to the DB.
    * **Local LRU** in each broker for message bodies, capped at 512 messages *and* 16 MiB (whichever comes first; a single message over 16 MiB isn't cached). A stored message never changes, so it can't go stale. Brokers keep no local latest ID: after a failover another broker may have written to the topic.
6. **Replicated DB (master + replicas):** Three DB nodes, each with its own append-only log on disk (`storage.db`, `storage2.db`, `storage3.db`).
    * **Election through etcd:** the master holds a leader key on a 2 s lease. If it dies, the node with the *longest* log takes over (about 2.5 s). The key's etcd revision is the master's **term**.
    * **Semi-synchronous replication:** the master streams its log to the replicas and acks a publish only after at least one replica has it, so an acknowledged write survives losing the master. With both replicas down, writes are refused (`DB_Unavailable`) rather than acked on one node.
    * **No split brain:** replicas reject writes from an older term (fencing), and the master stops taking writes 0.5 s before its lease could expire, even if it can't reach etcd.
    * **Reads:** message bodies are read from replicas (a message never changes, so a lagging replica is still right for what it has; if it doesn't have it yet, the broker asks the master). The latest ID comes from the shared cache or the master only.
    * A restarted node rejoins as a replica and catches up; lines it has that the master doesn't (never acked) are dropped.
7. **Storage hardening** (each DB node's log):
    * **Checksums**: every record is `#2;topic;id;producer;seq;base64(message);crc32`. At startup a torn last record (a write cut short) is dropped; a damaged record in the middle makes a single node refuse to start (there's no other copy), while a replica drops it and everything after and re-copies from the master. Older records without a checksum are still read.
    * **Any message text**: the message is base64 in the file and "everything after the 5th `;`" on the wire, so `;` and newlines are fine. Topic names are checked (letters, digits, `. _ - :`).
    * **Offset index**: each message's position is kept in RAM (4 bytes per message), so a read is one disk read instead of a scan of the whole file (2–7 ms instead of up to 3.7 s at 1M messages).
    * **Write errors are not acked**: if the disk is full or failing, the write is cut back off the file and refused (`DB_Unavailable` to the client); IDs are never reused. A master with a failing disk gives up the master role.
    * **fsync with group commit** (config line 7, default `on`): an acked write is on disk, not just in the OS cache, so it survives a power cut. Writes that arrive while one fsync runs are committed together in the next one, so many concurrent writers share the cost. `off` is ~5× faster for a single client but only survives process crashes.
8. **Interactive Client:** Multi-threaded CLI client supporting Pub/Sub and stress testing.

## Build Instructions

### Prerequisites
* C++17 compliant compiler
* Meson and Ninja build system
* libzmq (ZeroMQ)
* etcd (`sudo apt install etcd-server`), used for broker membership

### Steps to Compile
1. Setup the build directory and compile the project:
```bash
make
```
2. You are good to go, make uses meson in the backend.

## Quick Start (Default Configurations)
**One command:** `./run_tmux.sh` starts everything below in a tmux session, in order (`--fresh` empties the DB first; `./run_tmux.sh stop` stops it all). In any pane, Ctrl+C stops that node and Enter starts it again.

Or, by hand: open separate terminals and run the commands in this order:

#### Terminal 0: etcd (broker membership and DB master election)
Skip this if etcd already runs as a service (`apt install etcd-server` starts one on 127.0.0.1:2379).
```bash
etcd --data-dir /tmp/pubsub-etcd
```

#### Terminal 1: The Shared Cache
```bash
./build/cache_node/cache_node
```

#### Terminal 1b: The Database Nodes (one master, two replicas; they elect the master themselves)
```bash
./build/disk_node/disk_node                            # 8000
./build/disk_node/disk_node config/disk_node2.conf     # 8002 (another terminal)
./build/disk_node/disk_node config/disk_node3.conf     # 8003 (another terminal)
```
#### Terminal 2: The Gateways
```bash
./build/gateway/gateway                        # listens on 6001
./build/gateway/gateway config/gateway2.conf   # second terminal: listens on 6003
```

#### Terminal 3: Broker 1
```bash
./build/broker/broker 7001
```

#### Terminal 4: Broker 2
```bash
./build/broker/broker 7002
```
#### Terminal 5: The Client
```bash
./build/client/client --state client.state   # durable producer (see Key Features 4)
```
You can create as many clients as you like (each with its own state file, or without `--state`).


## Configuration Files
The system relies on config files in the config/ directory.

1. gateway.conf
    Line 1: Gateway Bind Address (where clients connect).
    Line 2: etcd endpoint, e.g. http://127.0.0.1:2379 (where brokers register).
    Line 3+: Address of the Brokers. Every gateway must list the same brokers in the same order.
    Pass another config to run more gateways: ./build/gateway/gateway config/gateway2.conf

2. broker.conf
    Line 1: etcd endpoint (where to register with a lease).
    Line 2: `etcd` (a replicated DB: find the master and replicas in etcd), or the address of a single DB node.
    Line 3 (optional): Shared cache address. Without it, every latest-ID read goes to the DB.

3. client.conf
    One gateway address per line. The client starts at a random one and fails over to the next.

4. disk_node.conf, disk_node2.conf, disk_node3.conf (one per DB node; pass the file as the first argument)
    Line 1: Client address (brokers connect here). Must be connectable, e.g. tcp://127.0.0.1:8000.
    Line 2: Shared cache address (only the master writes it), or `-` for none.
    Line 3: etcd endpoint. Leave lines 3+ out to run a single DB node with no replication (then use `tcp://*:8000` on line 1 if you like, and put its address on broker.conf line 2).
    Line 4: Replication address (the master sends its log here).
    Line 5: Storage file.
    Line 6: How many replicas must have a write before it is acked (default 1; 0 = asynchronous, faster but a master crash can lose acked writes).
    Line 7: fsync `on` (default: acked writes survive a power cut; group commit shares the cost) or `off` (flush to the OS only: survives a process crash, faster).

5. cache_node.conf
    Line 1: Cache Bind Address.
    Line 2: TTL in ms (default 5000). If the DB ever fails to update an entry, it is stale for at most this long.

## Client CLI Commands
Once the client is running, you can use these commands:

pub <topic> <msg> - Publish a message.
sub <topic> - Subscribe to a topic (monitor in background).
unsub <topic> - Stop monitoring.
latest <topic> - Get the ID of the newest message.
read <topic> <id> - Read a specific message.
stress <topic> <N> - Send N messages rapidly (stress test).
help - Show menu.
exit - Quit.

## Testing Fault Tolerance
To verify the system handles failures:



1. Start all nodes (etcd, Cache, the 3 DB nodes, both Gateways, Brokers, Client).
2. Run stress test 5000 in the Client.
3. Kill Broker 1 (Ctrl+C deregisters at once; `kill -9` is noticed when its lease expires, about 2 s).
4. You will see both Gateways mark it inactive and route traffic to Broker 2.
5. Restart Broker 1.
6. You will see both Gateways detect it coming back online.
7. Kill the Gateway the client is using: the client prints a failover line and continues on the other one.
8. Kill the Cache: the DB and Brokers print "Shared cache not answering" and keep working through the DB. Restart it: they print "Shared cache is back".
9. Kill the DB master (the node that printed "Serving as master"): about 2.5 s later another node prints "Elected master"; the client's publishes pause and continue. Restart the old one: it prints "I am a replica" and catches up.
10. Kill both replicas: publishes fail with `DB_Unavailable` (nothing is acked unless a replica has it); reads of existing messages still work. Restart one: publishes resume.
11. Kill the client (`kill -9`) after a `pub`, then start it again with the same `--state` file: on its first `pub` it keeps the same producer ID, gets a higher epoch, and reports what happened to the last message it sent ("already stored", or "not stored; resending it"). Nothing is stored twice. (The `stress` command publishes through its own per-run producer, so this applies to `pub`.) `prep/measure/exp_ha.py restart` tests it with 20 kills mid-publish.
