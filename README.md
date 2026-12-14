# TierLog

A Kafka-style distributed commit log, written from scratch in Go, that keeps recent data on the brokers' local disks and moves older data to cheap S3-compatible object storage, without losing a single acknowledged message.

## Final submission

Every graded part is in [deliverables/](deliverables).

| # | Part | Where |
|---|------|-------|
| 1 | Code | This repository |
| 2 | Project management | [deliverables/2-project-management.pdf](deliverables/2_Project_Management.pdf) |
| 3 | Experiments report | [deliverables/3-experiments-report.pdf](deliverables/3_Experiments_Report.pdf) |
| 4 | Community engagement | [deliverables/4-community-engagement.md](deliverables/4_Community_Engagement.md) |
| 5 | Presentation slides | [deliverables/5-presentation-slides.pptx](deliverables/5-presentation-slides.pdf) |

## Results at a glance

- **No acknowledged message was lost.** Across more than 4.4 million records written with `acks=all` (E2, E3, E4, E7, E8), including leader crashes, network splits and crashes in the middle of an upload, every acknowledged record was still there.
- **Safe writes cost almost nothing.** `acks=1` lost 18 records in 1 of 3 crash trials; `acks=all` lost none, at the same 4–5 ms median latency (E2).
- **Failover is automatic.** When a leader crashed, a new one took over in 6.46 s (median) and the old broker rejoined in 0.75 s (E3).
- **Tiering cuts storage cost by about 90%.** Local disk went from 1.41 GB to almost nothing, with 0.48 GB in object storage: about $244 → $24 per TB per month (E5).
- **The price is slower old reads.** Reading old data from object storage was about 14× slower than local disk (3.2 ms vs 44.6 ms per 1,000 records), and the cache helped only a little (36.1 ms) (E6).
- **Replacing a broker is much cheaper.** A new broker copied 78 MB in 1.6 s instead of 466 MB in 4.1 s: 6× less data, 2.6× faster (E7).


## Why we built it

Systems like Kafka are the backbone of most data pipelines: every click, order and log line is written to an append-only log that many services read. Kafka keeps every message on its brokers' local disks, usually as three copies. In the cloud this causes two problems:

- **Long history is expensive.** Keeping 10 TB of data means paying for 30 TB of fast disk, even though almost nobody reads data that is weeks old.
- **Replacing a broker is slow.** A new broker must copy all of its partitions' history before it can take over, so the more history you keep, the longer you run with one copy missing.

Kafka itself has since added tiered storage to fix this. We wanted to build the idea ourselves, from the storage engine up, to understand what it takes to move data off a broker **without ever losing an acknowledged message**, and then measure what it actually saves and what it costs.

## How it works

```
Producers ──► Brokers (3, Go) ─────────────► Consumers
               │  leader + 2 followers          ▲
               │  per partition                 │ old data read back
               │                                │ from object storage
               ├── recent segments: local disk  │
               └── closed segments ──► S3 / MinIO
                                   ▲
Raft controller (3 nodes): broker membership, leader election,
ISR, tiered-segment manifest, consumer-group offsets
```

| Part | What it does |
|------|--------------|
| Storage engine | Each partition is an append-only log split into segments (`.log` + sparse `.index`), with CRC32C checksums and crash recovery |
| Replication | Leader/follower replication with an in-sync replica set (ISR) and a high watermark. With `acks=all` a write is confirmed only once enough copies have it (min ISR = 2) |
| Raft controller | A 3-node Raft cluster (hashicorp/raft) that tracks brokers through heartbeats, elects a new leader only from the ISR, and uses leader epochs so an old leader can't keep writing |
| Tiered storage | Closed segments are uploaded to object storage, recorded in the controller's manifest, and only then deleted locally. Unique object keys and an orphan cleaner make a crash mid-upload safe |
| Remote reads | Consumers read old offsets transparently: the broker fetches the segment from object storage through a chunk cache |
| Broker replacement | A new or replaced broker copies only the recent local data and serves older offsets from object storage |
| Clients | Producer and consumer libraries, consumer groups with offsets stored in the controller, and the `tierlog` command-line tool |
| Testing | Failpoints to inject crashes at exact moments (before commit, before local delete, dropped fetches), a load generator and a loss checker that compares every acknowledged record with what the log holds |
| Monitoring | Prometheus metrics and Grafana dashboards |

## Experiments

Each experiment answers one question about a tradeoff. The full write-up is the [experiments report](deliverables/3-experiments-report.pdf). V1 experiments ran on one laptop with Docker Compose and MinIO.

| # | Question | Result |
|---|----------|--------|
| E1 | Does throughput grow with more partitions? | 1 → 3 partitions doubled throughput (53,611 → 105,131 records/s), then it fell: one laptop ran out of resources |
| E2 | What do safe writes (`acks=all`) cost compared with fast writes (`acks=1`)? | `acks=1` lost 18 records in 1 of 3 crash trials, `acks=all` lost none; median latency 4–5 ms for both |
| E3 | How fast does the cluster recover when a leader crashes? | New leader in 6.46 s median (max 7.13 s), about 8 s of total outage, old broker rejoined in 0.75 s; 1,659,996 acknowledged records, 0 lost |
| E4 | What happens when a leader is cut off from the network? | New leader in about 7.9 s; 599,998 acknowledged records, 0 lost |
| E5 | How much local disk does tiering save? | 1.41 GB local → almost 0, with 0.48 GB in object storage: about 90% cheaper |
| E6 | How much slower is reading old data? | Local 3.2 ms, warm cache 36.1 ms, cold 44.6 ms per 1,000 records: about 14× slower |
| E7 | How much faster is replacing a broker? | 466 MB in 4.1 s → 78 MB in 1.6 s: 6× less data, 2.6× faster |
| E8 | Is a crash in the middle of an upload safe? | 929,997 acknowledged records, 0 lost; 6 orphaned objects found and cleaned up across 930 segments |

Duplicates did happen (24 in E3, 14 in E4): TierLog delivers at least once, so a retried write can be stored twice. That is expected, and it is on our future-work list.

## Extra: TierLog on AWS (V2)

After the main results were in, we also ran TierLog on AWS (Learner Lab, t3.micro instances, real S3), in [aws/](aws). This is experimental and **not part of the submitted results**; see [aws/README.md](aws/README.md) and [aws/results/summary.md](aws/results/summary.md).

- One machine plateaued at about 20,000 records/s at only 58.5% CPU: the real limit was a single uploader (about 13 MB/s), so the disk filled to 99%.
- 3 controllers, 4 brokers and 2 load generators reached 60,000 records/s at 46 ms p99, with brokers at about 31% CPU.
- Losing a machine stopped all writes for 233 s on a single-node setup and for 0 s on the cluster (affected partitions paused 5.7–7.5 s).

## Run it

Needs [Docker Desktop](https://www.docker.com/products/docker-desktop/) to run the cluster and [Go 1.27+](https://go.dev/dl) for the command-line tool.

**1. Start the cluster** (3 controllers, 3 brokers, and MinIO):

```bash
docker compose up -d --build --wait
```

**2. Build the command-line tool and point it at the cluster:**

```bash
go build -o bin/ ./cmd/...
```

```powershell
$env:TIERLOG_BOOTSTRAP="localhost:19092"    # PowerShell
```

```bash
export TIERLOG_BOOTSTRAP=localhost:19092    # bash / zsh
```

**3. Try it out** (on Windows, use `bin\tierlog.exe`):

```bash
tierlog topic create orders --partitions 3 --rf 3
tierlog produce --topic orders --count 30000 --size 200 --acks all --quiet
tierlog topic describe orders
tierlog consume --topic orders --partition 0 --offset 0 --max 5
```

`topic describe` shows which data is still on local disk and which has moved to object storage. You can browse the uploaded segments in the MinIO console at http://localhost:9001 (user `minioadmin`, password `minioadmin`).

**4. Run the tests:**

```bash
go test ./...
```

**5. Stop and reset everything:**

```bash
docker compose down -v
```

## Team

| Member | Built |
|--------|-------|
| Viraj Sheth | The core system: storage engine, brokers, replication and ISR, the Raft controller and failover, tiered storage and remote reads, broker replacement, producer and consumer clients |
| Jiayi Su | The test setup: load generator, loss checker, the experiment runs E1–E8 and their results and charts |
| Anurag Bheemappa Gnanamurthy | The AWS deployment (Terraform and the V2 experiments), plus hands-on testing of the system |