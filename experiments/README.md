# TierLog experiments

Everything needed to reproduce the results in the experiments report: a load
generator and loss checker (`cmd/tierlog-bench`), one script per experiment,
Prometheus + Grafana dashboards, and a chart script.

Owner: Jiayi Su (testing setup, fault injection, observability).

## Tools

`go build -o bin/ ./cmd/tierlog ./cmd/tierlog-bench` builds:

| Command | What it does |
|---|---|
| `tierlog-bench produce` | Open-loop load generator: sends at a fixed rate (or as fast as `--max-inflight` allows with `--rate 0`), so a slow broker shows up as latency, not as a lower send rate. Writes `summary.json` (throughput, p50/p95/p99 send→ack latency after warm-up), `timeseries.csv` (per second) and `acked.csv` (every acknowledged record: run, seq, partition, offset, timestamps). |
| `tierlog-bench verify` | Loss checker. Reads every partition from its earliest offset (through object storage) up to the high watermark and reports acknowledged records that are **missing**, acknowledged offsets that now hold a **different record**, and **duplicates**. Exits 3 on failure. |
| `tierlog-bench read` | Read latency for recent (local disk) vs. old (object storage) offsets; same `--seed` reruns the same offsets for a warm-cache comparison. |
| `tierlog-bench state` | Leader / ISR per partition; can block until a new leader is elected or a broker rejoins the ISR (used to time failover). |

Each record value starts with `<run>:<seq>|`, which is how the loss checker
matches what it reads back to what was acknowledged.

## Fault injection

- **Crashes:** `docker compose kill` (SIGKILL) on the current leader's container.
- **Network split:** TierLog's built-in failpoints `replication.drop-fetch` and
  `broker.drop-controller-rpc`, armed over HTTP on the leader's admin port.
- **Crash while tiering:** failpoints `tiered.after-upload-before-index`,
  `tiered.before-commit`, `tiered.before-local-delete` armed with `1*crash`.

## Running

Prerequisites: Docker Desktop, Go 1.27+, curl, Python 3 with matplotlib
(`pip install matplotlib`). Run from the repository root (WSL/macOS/Linux shell).

```bash
bash experiments/smoke.sh            # 2 min: cluster + load + loss checker work end to end
bash experiments/e3_crash.sh         # E3 crash recovery        (~15 min)
bash experiments/e8_tier_crash.sh    # E8 crash during a move   (~6 min)
bash experiments/e5_e6_e7_tiering.sh # E5 storage, E6 old reads, E7 broker replacement (~20 min)
bash experiments/e4_partition.sh     # E4 network split         (~5 min)
bash experiments/e2_acks.sh          # E2 acks=1 vs acks=all    (~15 min)
bash experiments/e1_scaling.sh       # E1 scaling               (~20 min)
python3 experiments/charts.py        # results/charts/*.png + results/summary.md
```

Or everything in priority order: `bash experiments/run_all.sh`.

Watch live: prefix any script with `MONITORING=1` and open Grafana at
http://localhost:3000 (dashboard **TierLog experiments**: throughput, latency by
acks, ISR, leader epochs, elections, bytes per tier, uploads, local vs. remote
fetch latency).

Useful knobs (environment variables): `KILLS`, `RATE`, `DUR`, `TRIALS`, `HOLD`,
`TIERLOG_SESSION_TIMEOUT` (e.g. `3s` for the detection-speed trade-off in E3),
`TIERLOG_LOCAL_RETENTION`.

Each run writes to `results/<experiment>/<timestamp>/`.

| Experiment | Script | Trade-off |
|---|---|---|
| E1 Scaling | `e1_scaling.sh` | throughput vs. coordination cost |
| E2 Safe vs. fast | `e2_acks.sh` | latency vs. safety (and loss under a crash) |
| E3 Crash recovery | `e3_crash.sh` | detection speed vs. false failovers |
| E4 Network split | `e4_partition.sh` | availability vs. consistency (CAP) |
| E5 Storage savings | `e5_e6_e7_tiering.sh` | cost vs. read speed |
| E6 Reading old data | `e5_e6_e7_tiering.sh` | cost vs. read speed |
| E7 Replacing a broker | `e5_e6_e7_tiering.sh` | recovery time vs. cost |
| E8 Crash during a move | `e8_tier_crash.sh` | safety of upload-then-delete |

## Limitations

All containers share one machine, so E1 measures how TierLog spreads work, not
the capacity of separate servers: CPU and disk are shared, and adding brokers
on one laptop cannot add hardware. Network faults are simulated with failpoints
inside the brokers rather than by cutting real links.
