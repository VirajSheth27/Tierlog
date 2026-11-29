# TierLog

TierLog is a Kafka-style distributed commit log written from scratch in Go. It keeps recent data on the brokers' local disks and automatically moves older data to cheap S3-compatible object storage (MinIO). When a consumer asks for old data, TierLog reads it back from object storage without the consumer noticing.

It is a university project for a Scalable Distributed Systems course.

---

## Contents

1. [The problem and our solution](#1-the-problem-and-our-solution)
2. [What TierLog does](#2-what-tierlog-does)
3. [How it works (short version)](#3-how-it-works-short-version)
4. [Requirements](#4-requirements)
5. [Start the cluster (one command)](#5-start-the-cluster-one-command)
6. [Demo walkthrough](#6-demo-walkthrough)
7. [Running the tests](#7-running-the-tests)
8. [Resetting everything](#8-resetting-everything)
9. [Configuration](#9-configuration)
10. [Metrics reference](#10-metrics-reference)
11. [Failpoints reference (for testing crashes)](#11-failpoints-reference-for-testing-crashes)
12. [Guarantees and limitations](#12-guarantees-and-limitations)
13. [Project layout](#13-project-layout)

---

## 1. The problem and our solution

**The problem.** Kafka stores every message on its brokers' local disks, usually three copies of each. In the cloud this causes two problems:

- **Long retention is expensive.** Keeping 10 TB of history needs 30 TB of fast disk.
- **Replacing a broker is slow.** A new broker must copy *all* of its partitions' data before it can help.

**Our solution.** TierLog splits each partition's log into two tiers:

| Tier | Where | What lives there |
|---|---|---|
| Local | each broker's disk, replicated 3 times | recent data |
| Remote | object storage (MinIO / S3), stored once | older, closed segments |

Closed segments are uploaded to object storage. After the upload is safely recorded, the local copies are deleted. Reads of old offsets are served from object storage, so this is transparent to consumers.

A new or replaced broker copies only the recent local data, not the whole history. In our tests a replaced broker copied about **1–7% of the log** instead of 100%.

---

## 2. What TierLog does

- **Topics and partitions.** Producers write to topics split into partitions. Each partition is an append-only log, and every record gets an offset (0, 1, 2, …) assigned by the partition leader.
- **Storage engine.**
  - Each partition is stored as segment files with a sparse offset index.
  - Every record batch carries a CRC32C checksum.
  - Crash recovery cuts off half-written data on restart.
- **Replication.**
  - Each partition has 3 replicas: one leader and two followers. Followers pull data from the leader.
  - The leader tracks the in-sync replicas (**ISR**) and the **high watermark**: the highest offset every in-sync replica has.
  - Consumers only read up to the high watermark.
- **Acks.**
  - `acks=1` is confirmed once the leader has written the records.
  - `acks=all` is confirmed only once every in-sync replica has them.
  - With the default minimum ISR of 2, `acks=all` writes are refused if only the leader is left.
- **Raft controller.** Three controller nodes use `hashicorp/raft` to agree on cluster metadata: brokers, leaders, ISRs, leader epochs, the list of segments in object storage, and consumer group offsets. Brokers send heartbeats to the controller.
- **Failover.**
  - When a broker stops heartbeating, the controller picks a new leader, only ever from the ISR, and increases the partition's leader epoch.
  - Requests carrying an old epoch are rejected.
  - A returning old leader drops any records the new leader doesn't have, then catches up as a follower.
- **Tiered storage.**
  - Closed segments that lie fully below the high watermark are uploaded.
  - An upload is recorded in the controller *before* local copies are deleted.
  - Crashes during upload never lose data, and retried uploads are safe.
  - Old offsets are read back from object storage transparently.
  - Retention by size or age removes old data from object storage too.
- **Clients.**
  - **Producer library:** key-based partitioning, batching, async sends, retries, and finds the new leader after a failover.
  - **Consumer library:** read from any offset, plus consumer groups with committed offsets.
- **CLI** to create topics, produce, consume, describe partitions and the cluster, inspect consumer groups, and arm failpoints.
- **Observability.** Prometheus metrics on every broker and controller, and structured JSON logs.
- **Test hooks.** Named failpoints can pause or crash a node at precise moments, for example right before an upload is recorded or right before a local segment is deleted.

---

## 3. How it works (short version)

```
                 ┌──────────────── controller quorum (Raft) ────────────────┐
                 │  controller-1        controller-2        controller-3    │
                 │  metadata: brokers, leaders, epochs, ISR, remote segments,│
                 │  consumer group offsets                                   │
                 └──────▲───────────────────▲──────────────────▲────────────┘
     register,heartbeat │  AlterPartition,  │ CommitRemoteSegment
     pull metadata      │  ISR changes      │
                 ┌──────┴──────┐     ┌──────┴──────┐     ┌──────┴──────┐
 producers ───►  │  broker-1   │◄────│  broker-2   │────►│  broker-3   │  ◄─── consumers
 consumers ◄───  │ local disk  │fetch│ local disk  │fetch│ local disk  │
                 └──────┬──────┘     └──────┬──────┘     └──────┬──────┘
                        │ upload closed segments / read old offsets
                        ▼                   ▼                   ▼
                 ┌──────────────────────────────────────────────────────┐
                 │                 MinIO (S3-compatible)                │
                 └──────────────────────────────────────────────────────┘
```

**The life of a record:**
1. The producer sends a batch to the partition leader.
2. The leader appends it to its local log.
3. The followers fetch it.
4. Once every in-sync replica has it, the high watermark moves past it and `acks=all` is confirmed.
5. Later its segment closes, is uploaded to MinIO and recorded in the controller, and the local copies are deleted.
6. A consumer reading that offset is served from MinIO through a local chunk cache.

---

## 4. Requirements

- **Docker Desktop**, to run the cluster (3 controllers, 3 brokers and MinIO).
- **Go 1.27+**, to run the CLI and the tests on your machine. Docker alone is enough to *run* the cluster, but you'll want Go for the CLI.

Everything else (MinIO, the protobuf tools) runs inside Docker.

---

## 5. Start the cluster (one command)

```bash
docker compose up -d --build --wait
```

`--wait` returns once every container is healthy, which takes about 30 seconds. Check it with:

```bash
docker compose ps
```

**What is running:**

| Service | From your machine | Notes |
|---|---|---|
| broker-1 / 2 / 3 | `localhost:19092`, `localhost:29092`, `localhost:39092` | client port (gRPC) |
| broker metrics | `localhost:19100`, `29100`, `39100` | `/metrics`, `/healthz`, `/failpoints` |
| controller-1 / 2 / 3 | `localhost:19093`, `29093`, `39093` | gRPC |
| controller metrics | `localhost:19200`, `29200`, `39200` | `/metrics`, `/healthz`, `/failpoints` |
| MinIO API | `localhost:9000` | S3 API |
| **MinIO console** | **http://localhost:9001** | user `minioadmin`, password `minioadmin` |

**Seeing tiering quickly.** By default segments are 1 MiB and stay on local disk for 60 s after upload. For a demo, use smaller segments and a short local retention so you see tiering within seconds:

```powershell
# PowerShell
$env:TIERLOG_SEGMENT_BYTES="65536"; $env:TIERLOG_LOCAL_RETENTION="5s"
docker compose up -d --build --wait
```

```bash
# bash / zsh
export TIERLOG_SEGMENT_BYTES=65536 TIERLOG_LOCAL_RETENTION=5s
docker compose up -d --build --wait
```

Keep these variables set in the terminal where you run later `docker compose` commands. If you don't, a container that Compose recreates (for example in the broker replacement demo) comes back with the default settings.

### The CLI

Build it once:

```bash
go build -o bin/ ./cmd/...        # creates bin/tierlog (bin\tierlog.exe on Windows)
```

You can also run any command with `go run ./cmd/tierlog <command>`.

Point it at the cluster:

```powershell
$env:TIERLOG_BOOTSTRAP="localhost:19092"      # PowerShell
```

```bash
export TIERLOG_BOOTSTRAP=localhost:19092      # bash / zsh
```

The CLI works out on its own that it is outside the Docker network and uses the `localhost` ports above. Run `tierlog help` for every command, and `tierlog <command> -h` for its flags.

---

## 6. Demo walkthrough

The commands below use `tierlog`; on Windows use `bin\tierlog.exe`. Start the cluster with the demo settings from [section 5](#5-start-the-cluster-one-command).

### 6.1 Look at the cluster

```bash
tierlog cluster describe
```

This shows 3 brokers (all `alive`) and the 3 controllers, one of which is `Leader`.

### 6.2 Create a topic and write data

```bash
tierlog topic create orders --partitions 3 --rf 3
tierlog produce --topic orders --count 30000 --size 200 --acks all --quiet
```

`--rf 3` means 3 replicas per partition. The minimum ISR defaults to 2.

### 6.3 Watch the data move to object storage

Wait about 10 seconds, then:

```bash
tierlog topic describe orders
```

```
TOPIC   PART  LEADER  EPOCH  P-EPOCH  REPLICAS  ISR      HW     LEO    LOG-START  LOCAL          REMOTE     REMOTE-SEGS
orders  0     3       0      0        [3,1,2]   [3,1,2]  10000  10000  0          [9885..10000)  [0..9884]  33
```

- **HW** is the high watermark. **LEO** is the log end offset.
- **LOCAL** is what is still on the brokers' disks. **REMOTE** is what lives in MinIO.
- **EPOCH** is the leader epoch. **P-EPOCH** increases on every ISR change.

Open the **MinIO console** (http://localhost:9001) and browse the `tierlog` bucket. You'll see `orders/<partition>/…​.log` and `.index` objects.

### 6.4 Read old data (served from MinIO)

```bash
tierlog consume --topic orders --partition 0 --offset 0 --max 5
tierlog consume --topic orders --from-beginning > all.txt    # reads everything; prints "consumed N records"
```

Offset 0 is no longer on any broker's disk, yet it is returned. The broker metric below counts the bytes served from object storage:

```bash
curl -s localhost:19100/metrics | grep 'fetch_bytes_total.*remote'
```

### 6.5 Kill a leader (failover)

```bash
docker compose kill broker-1
```

After about the session timeout (6 s), run these:

```bash
tierlog topic describe orders     # partitions led by broker 1 have a new leader and a higher EPOCH
tierlog cluster describe          # broker 1 shows as "fenced"
tierlog produce --topic orders --count 1000 --acks all --quiet   # writes keep working
docker compose start broker-1     # it rejoins as a follower and catches up
```

### 6.6 Replace a broker (it copies only recent data)

Simulate a broken disk: stop broker 2, delete its data, and start it again with the same ID.

```bash
docker compose stop broker-2
docker compose rm -f broker-2
docker volume rm tierlog_broker2-data
docker compose up -d --wait broker-2
```

Check how many bytes it copied from the leaders:

```bash
curl -s localhost:29100/metrics | grep replica_fetched_bytes_total
docker compose logs broker-2 | grep "bootstrapped replica"
```

It copied only the `LOCAL` range (tens of KB), not the megabytes held in MinIO.

### 6.7 Consumer groups

Open two terminals and run the same command in both:

```bash
tierlog consume --topic orders --group analytics --from-beginning --follow
```

In a third terminal:

```bash
tierlog group describe analytics
```

You'll see 2 members splitting the 3 partitions, plus the committed offsets. Stop one consumer (Ctrl+C) and the other takes over its partitions. It continues from the committed offsets rather than starting over.

### 6.8 Kill the controller leader

```bash
tierlog controller status        # note which node is Leader, e.g. c2
docker compose kill controller-2
tierlog controller status        # a new leader is elected within a few seconds
docker compose start controller-2
```

### 6.9 Crash a broker at a precise moment (failpoints)

```bash
tierlog failpoint set --admin localhost:39100 tiered.before-local-delete=pause
tierlog failpoint list --admin localhost:39100       # "waiting" > 0 once a delete is blocked there
tierlog failpoint clear --admin localhost:39100
```

See [section 11](#11-failpoints-reference-for-testing-crashes) for every failpoint and action.

---

## 7. Running the tests

| What | Command | Time (approx.) |
|---|---|---|
| All tests | `go test ./...` | 2–3 min |
| Quick run | `go test -short ./...` | ~1.5 min |
| With the race detector (in Linux) | `docker compose run --rm test` | 3–4 min |
| Fuzz the record decoder | `go test -run=^$ -fuzz=FuzzBatchRecords -fuzztime=30s ./internal/storage/` | 30 s |
| S3 store against real MinIO | `TIERLOG_TEST_S3_ENDPOINT=localhost:9000 go test ./internal/objstore/` (needs `docker compose up -d minio`) | seconds |

About the runs:
- **Quick run:** `-short` skips most of the every-byte crash-recovery sweep, which is slow on Windows because fsync is slow there.
- **Race detector:** it needs a C compiler, so it runs in a Linux container. The Docker run uses `-p 2` so the disk-heavy storage tests don't starve the timing-sensitive cluster tests.

**What the tests cover:**
- **Storage:** truncating a log at every byte position and reopening it, corrupted segments, follower truncation.
- **Controller:** the Raft state machine, including a randomized property test that a leader is only ever elected from the ISR.
- **In-process clusters** (3 controllers and 3 brokers, see [internal/testcluster](internal/testcluster)):
  - Leader crash with no acknowledged data lost.
  - An isolated leader can't acknowledge `acks=all` writes and is truncated when it comes back.
  - Partitions stay offline rather than electing an out-of-sync replica.
  - Tiering: crash before the upload is recorded (orphaned objects get cleaned up), crash before a local delete, broker replacement, retention.
  - Consumer group rebalance, and committed offsets surviving a controller failover.

**Regenerating the protobuf code** (after editing `proto/`):

```bash
docker compose run --rm buf
```

---

## 8. Resetting everything

```bash
docker compose down -v      # stops the cluster and deletes all data (brokers, controllers, MinIO)
```

Drop `-v` to stop it but keep the data.

---

## 9. Configuration

Every setting is a command-line flag, and also an environment variable: flag `--foo-bar` = `TIERLOG_FOO_BAR`. If both are set, the flag wins. Durations accept `6s`, `500ms`, or a plain number of milliseconds.

**Settings exposed in `docker-compose.yml`.** Override them from your shell or a `.env` file:

| Variable | Default | Meaning |
|---|---|---|
| `TIERLOG_SESSION_TIMEOUT` | `6s` | broker declared dead after this long without a heartbeat; a broker also stops accepting writes if it can't reach the controller for this long |
| `TIERLOG_HEARTBEAT_INTERVAL` | `1s` | broker → controller heartbeat interval |
| `TIERLOG_REPLICA_LAG_TIME_MAX` | `10s` | a follower that hasn't caught up for this long is removed from the ISR |
| `TIERLOG_SEGMENT_BYTES` | `1048576` | roll a new segment after this many bytes (only closed segments are tiered) |
| `TIERLOG_LOCAL_RETENTION` | `60s` | keep a tiered segment on local disk at least this long |
| `TIERLOG_ORPHAN_GRACE` | `1h` | delete unreferenced objects in MinIO older than this |
| `TIERLOG_RETENTION_INTERVAL` | `30s` | how often the controller enforces topic retention |
| `TIERLOG_GROUP_SESSION_TIMEOUT` | `10s` | consumer group member timeout (also the rebalance timeout) |
| `TIERLOG_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

**Other useful flags:**
- **Broker:** `--segment-max-age` (10m), `--flush-interval` (1s), `--flush-every-write`, `--default-min-isr` (2), `--tier-check-interval` (2s), `--remote-cache-bytes` (256 MiB), `--tiering` (true), `--s3-endpoint`, `--s3-bucket`.
- **Controller:** `--raft-heartbeat-timeout` (1s), `--raft-election-timeout` (1s), `--raft-snapshot-threshold` (1024), `--raft-snapshot-interval` (2m), `--orphan-scan-interval` (5m).

Run `tierlog-broker -h` or `tierlog-controller -h` for the full list.

**Per-topic settings** (`tierlog topic create`):

| Flag | Default | Meaning |
|---|---|---|
| `--partitions` | 1 | number of partitions |
| `--rf` | 3 | replication factor |
| `--min-isr` | 2 if rf ≥ 2, else 1 | minimum ISR for `acks=all` |
| `--retention` | forever | total retention, including object storage |
| `--retention-bytes` | unlimited | total retention by size |

---

## 10. Metrics reference

Every broker and controller serves Prometheus metrics at `http://<admin-addr>/metrics`. In Docker Compose that is `localhost:19100`, `29100`, `39100` for brokers and `localhost:19200`, `29200`, `39200` for controllers. All names start with `tierlog_`. A unit test checks that the two broker and controller lists below match the code exactly.

### Broker

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tierlog_produce_records_total` | counter | topic | records appended as leader |
| `tierlog_produce_bytes_total` | counter | topic | bytes appended as leader |
| `tierlog_fetch_bytes_total` | counter | topic, source=`local`\|`remote`, kind=`consumer`\|`replica` | bytes returned by Fetch. `kind="replica"` counts bytes copied to followers, which shows broker-replacement cost on the leader side |
| `tierlog_produce_latency_seconds` | histogram | acks=`1`\|`all` | produce request latency |
| `tierlog_fetch_latency_seconds` | histogram | source | consumer fetch latency, local vs object storage |
| `tierlog_partition_leader_epoch` | gauge | topic, partition | leader epoch known by this broker |
| `tierlog_partition_isr_size` | gauge | topic, partition | ISR size (leader only) |
| `tierlog_partition_under_replicated` | gauge | topic, partition | 1 if ISR < replicas (leader only) |
| `tierlog_partition_hw` | gauge | topic, partition | high watermark |
| `tierlog_partition_leo` | gauge | topic, partition | log end offset |
| `tierlog_replica_lag_offsets` | gauge | topic, partition, replica | leader LEO minus follower LEO (leader only) |
| `tierlog_leader_changes_total` | counter | topic, partition | leadership changes seen by this broker |
| `tierlog_replica_fetched_bytes_total` | counter | topic, partition | bytes this broker copied from leaders as a follower, which shows broker-replacement cost on the new broker |
| `tierlog_storage_bytes` | gauge | topic, partition, tier=`local`\|`remote` | bytes per storage tier (remote reported by the leader) |
| `tierlog_segments` | gauge | topic, partition, tier | segments per tier |
| `tierlog_tiered_uploads_total` | counter | result=`success`\|`error`\|`already_committed` | segment uploads |
| `tierlog_tiered_upload_seconds` | histogram | | time to upload and record one segment |
| `tierlog_tiered_upload_bytes_total` | counter | | bytes uploaded |
| `tierlog_local_segment_deletes_total` | counter | | local segments deleted after tiering or retention |
| `tierlog_remote_cache_hits_total` | counter | | remote reads served from the local chunk cache |
| `tierlog_remote_cache_misses_total` | counter | | remote reads fetched from object storage |
| `tierlog_recovery_truncated_bytes_total` | counter | | bytes cut off by crash recovery at startup |

Leader-only series disappear from a broker when it stops being the leader, so you can sum them across brokers.

### Controller

| Metric | Type | Meaning |
|---|---|---|
| `tierlog_raft_state` | gauge | 1 on the Raft leader, 0 elsewhere |
| `tierlog_raft_term` | gauge | current Raft term |
| `tierlog_raft_commit_seconds` | histogram | time for a metadata change to be committed |
| `tierlog_controller_metadata_version` | gauge | metadata version applied by this node |
| `tierlog_brokers_alive` | gauge | registered brokers that are not fenced |
| `tierlog_elections_total` | counter | partition leader elections (counted on the leader) |
| `tierlog_offline_partitions` | gauge | partitions without a leader |
| `tierlog_remote_segments_committed_total` | counter | segments recorded in object storage metadata |
| `tierlog_orphans_deleted_total` | counter | unreferenced objects removed from object storage |
| `tierlog_remote_segments_retention_deleted_total` | counter | remote segments removed by retention |

### Client libraries

The producer and consumer libraries export these when you pass a Prometheus registerer (`producer.Config.Metrics` or `consumer.Config.Metrics`). A load generator can then serve them on its own `/metrics`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `tierlog_producer_records_sent_total` | counter | | records acknowledged by brokers |
| `tierlog_producer_retries_total` | counter | | produce requests retried (leader change, timeout, …) |
| `tierlog_producer_errors_total` | counter | code | records that failed permanently, by error code |
| `tierlog_consumer_lag` | gauge | topic, partition | high watermark minus the consumer position |
| `tierlog_consumer_records_total` | counter | topic | records returned by Poll |

**Health:** `GET /healthz` returns `200 ok` when the node is ready.
- **Broker:** registered and in contact with the controller.
- **Controller:** knows a Raft leader.

**Logs:** all nodes log structured JSON to stderr, viewable with `docker compose logs <service>`.

---

## 11. Failpoints reference (for testing crashes)

A failpoint is a named spot in the code that can be armed to misbehave on purpose.

### Names

| Name | Where it fires |
|---|---|
| `tiered.before-commit` | broker (leader): after a segment's objects are uploaded, **before** the upload is recorded in the controller. A crash here leaves orphan objects and loses no data. |
| `tiered.before-local-delete` | broker (any replica): right **before** a tiered local segment is deleted |
| `tiered.after-upload-before-index` | broker: between uploading the `.index` object and the `.log` object |
| `storage.after-append-before-fsync` | broker: after a batch is written to the log, before any fsync |
| `replication.before-hw-advance` | broker (leader): before the high watermark moves |
| `replication.drop-fetch` | broker (leader): replica fetches fail, so followers can't copy data (simulates a network split) |
| `broker.drop-controller-rpc` | broker: every call to the controller fails (simulates isolation from the controller) |
| `controller.before-apply-fence` | controller (leader): before it fences a broker that stopped heartbeating |

### Actions (the "spec")

| Spec | Effect |
|---|---|
| `pause` | block at that point until the failpoint is cleared |
| `sleep(500ms)` | delay, then continue |
| `error` | make the operation fail |
| `crash` | exit the process immediately (exit code 137, like `kill -9`) |
| `crash-once` | crash only the first time, even across restarts (a marker file is kept in the node's data directory) |
| `off` | disarm |

Put `N*` in front to fire only N times, e.g. `1*crash` or `3*error`.

### Three ways to arm them

1. **HTTP**, at runtime, on the node's admin port:
   ```bash
   curl -X PUT  localhost:19100/failpoints/tiered.before-commit -d 'crash'     # arm
   curl         localhost:19100/failpoints                                     # list (JSON: armed, hits, waiting)
   curl -X DELETE localhost:19100/failpoints/tiered.before-commit              # disarm one
   curl -X DELETE localhost:19100/failpoints                                   # disarm all
   ```
2. **CLI**:
   ```bash
   tierlog failpoint set   --admin localhost:19100 tiered.before-commit=crash
   tierlog failpoint list  --admin localhost:19100
   tierlog failpoint clear --admin localhost:19100 [name]
   ```
   Inside the Docker network you can use `--broker <id>` instead of `--admin`.
3. **Environment variable at startup**, semicolon-separated:
   ```bash
   TIERLOG_FAILPOINTS="tiered.before-commit=crash-once;tiered.before-local-delete=pause"
   ```
   To use this on a single Compose service, add it to that service's `environment:`. Use `crash-once` rather than `crash`; otherwise the restarted container crashes again at the same spot.

Notes on actions:
- **`pause`:** clearing the failpoint releases the paused operation. The `waiting` field in the list output shows how many operations are blocked there.
- **`crash`:** with `restart: unless-stopped`, Docker restarts the container afterwards, which is what a crash test usually wants.

---

## 12. Guarantees and limitations

**Guarantees** (each one is checked by the tests):
- **No acknowledged `acks=all` record is lost**, across leader crashes and network partitions.
  - An isolated leader can't acknowledge `acks=all` writes: its followers stop fetching from it, and the controller rejects its ISR changes because its leader epoch is stale.
- **Consumers never see data beyond the high watermark.**
- **Leaders are only ever elected from the ISR.** If no ISR member is alive, the partition stays offline rather than electing an out-of-sync replica.
- **A local segment is never deleted before its upload is recorded in the controller.**

**Limitations:**
- **At-least-once delivery.** A producer retry after a lost acknowledgement can write a record twice. There is no idempotent producer.
- **`acks=1` writes can be lost** if the leader dies before followers copy them. That is the meaning of `acks=1`.
- **Leadership doesn't move back** after a broker restarts (no preferred-leader rebalancing). One broker can end up leading most partitions.
- **No TLS, authentication, compression or log compaction.**
- **Brokers pull metadata on each heartbeat (1 s),** so they learn about changes up to about a second late. Clients wait briefly for a topic that was just created.
- **MinIO image:** the official MinIO images can no longer be pulled from Docker Hub or quay.io. `docker-compose.yml` uses `alpine/minio:RELEASE.2025-10-15T17-29-55Z`, a community build of the last MinIO release. Any S3-compatible store works: change the image, or point `TIERLOG_S3_ENDPOINT` elsewhere.

---

## 13. Project layout

```
proto/tierlog/v1/        gRPC API (broker.proto, controller.proto, common.proto)
gen/tierlog/v1/          generated Go code (committed; regenerate with `docker compose run --rm buf`)
cmd/
  tierlog-broker/        broker binary
  tierlog-controller/    controller binary
  tierlog/               CLI
internal/
  storage/               record batches, segments, offset index, leader-epoch cache, crash recovery
  replication/           the acks=all wait queue ("purgatory")
  broker/                broker service, partitions, follower fetcher, ISR changes, tiering loop
  controller/            Raft state machine, failover, consumer group coordinator, retention, orphan cleanup
  tiered/                object keys, segment upload, remote reader, chunk cache
  objstore/              object store interface: MinIO/S3 and in-memory
  failpoint/             failpoint registry
  metrics/               Prometheus metric definitions
  admin/                 /metrics, /healthz, /failpoints HTTP server
  config/                flags and TIERLOG_* environment variables
  testcluster/           in-process cluster used by the integration tests
client/                  shared client code (errors, metadata, controller client, metrics)
  producer/              producer library
  consumer/              consumer library (incl. consumer groups)
test/integration/        whole-cluster tests: failover, isolation, tiering crashes, replacement, groups
docker-compose.yml       the local cluster plus the `buf` and `test` tool services
Dockerfile               builds all binaries; also the protobuf tool image
CLAUDE.md                developer notes, including planned chaos-testing and dashboard work
```
