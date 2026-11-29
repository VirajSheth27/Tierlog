# TierLog

TierLog is a Kafka-style distributed commit log written from scratch in Go, with tiered storage. It was built as a project for a Scalable Distributed Systems course.

## The problem

Kafka stores every message on its brokers' local disks, usually as three copies. In the cloud, this makes keeping long history expensive (10 TB of data needs 30 TB of fast disk), and replacing a broker is slow because it must copy all of its data before it can serve traffic.

## Our solution

TierLog keeps recent data on the brokers' local disks and automatically moves older data to cheap S3-compatible object storage (MinIO). Consumers can still read old data, which is fetched from object storage transparently. A new or replaced broker only needs to copy the recent local data, not the whole history.

## What it does

TierLog splits topics into partitions replicated across three brokers, with a Raft-based controller that elects new leaders automatically when a broker fails, so no acknowledged message is lost. It includes producer and consumer libraries, consumer groups, a command-line tool, and Prometheus metrics.

## Requirements

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) to run the cluster
- [Go 1.27+](https://go.dev/dl) to use the command-line tool

## How to run it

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