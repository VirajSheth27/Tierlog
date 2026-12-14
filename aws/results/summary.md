# TierLog on AWS: basic vs scaled — summary (2026-12-14)

**V2 experimental: AWS deployment, not part of the submitted results.** V1 (the submitted project) ran on one machine with Docker Compose.

Plan run: the **expandable 1-hour fast track, core only** (checkpoints CP-B, CP-S1, CP-S2 not taken).
Details and evidence: `basic/FINDINGS.md`, `scaled/FINDINGS.md`, and each run folder (`verdict.txt`, bench output,
`cloudwatch.csv`, `peaks.txt`, `cw-*.png`, node logs). All runs VALID (no loadgen above 80% CPU).

## Scale-out throughput (same 2 loadgens, topic `bench`: 12 partitions, RF 1, acks=all, 1 KB records)
| Offered (rec/s) | Basic: acked/s · p99 | Scaled: acked/s · p99 |
|---|---|---|
| 10,000 | 10,000 · 98 ms | 10,000 · 18 ms |
| 20,000 | 20,000 · 35 ms | 20,000 · 32 ms |
| 40,000 | 19,980 · 132 ms (plateau) | 40,000 · 20 ms |
| 60,000 | 25,699 · 150 ms (burst, then disk full) | 60,000 · 46 ms |

| CPU per machine (peak 1-min) | Basic | Scaled |
|---|---|---|
| TierLog | node-1: 58.5% | each broker: 30–32% |
| Loadgens | 43% / 41% | 50% / 48% |

**The picture differs from the expected "CPU pinned at 100%".** Basic's wall was not CPU (58.5%) but **tiering**: one S3 uploader
drains ≈ 13 MB/s while ≈ 20–60 MB/s arrives, so the 8 GB disk filled (99%) and throughput collapsed. Scaled spreads the same load
over 4 brokers with 4 uploaders (≈ 51 MB/s together) and acked 3× basic's sustained capacity without reaching its own limit.
This replaces the single-laptop E1 result (where more brokers gave no gain) with a real one.

## Bottlenecks: basic vs scaled
| Bottleneck | Basic evidence | Scaled | Result |
|---|---|---|---|
| Capacity (B1) | Plateau ≈ 20k/s, collapse above | 60k/s, limit not reached | ✅ Resolved |
| Tiering lag (B7) | 1 uploader 13 MB/s → disk 99% | 4 × 12.8 MB/s | ✅ Reduced (per-broker ceiling unchanged) |
| Overload (B2) | Disk > 80% in ~170 s | 3 min clean, p99 18 ms | ✅ Resolved |
| Network (B3, 64 KB) | 113 MB/s | 202 MB/s (loadgen-limited) | ✅ Improved |
| Machine loss (B9) | 233 s total outage | 0 s at zero; partitions pause 5.7–7.5 s | ✅ Resolved |
| Recovery (B11) | first write 20 s after restart, steady after 95 s | ≈ 7.5 s failover | ✅ Resolved |
| Controller loss (B10) | 48/55 s zero acks, 30,351 failed | new Raft leader, 0 s at zero, 0 failed | ✅ Resolved |
| Team E3 (3 kills) | — | new leader 7.26 s median (local 6.46 s), 0 failed | Matches local |

## Limits of this run (be honest about these)
- **Scaled had 4 brokers, not 6:** Learner Lab runs at most 9 instances (observed: the 10th and 11th were shut down at launch).
- B3 lasted 40 s, so it shows t3.micro **burst** network, not the sustained baseline.
- S-B9 comes from one loadgen's `acked.csv` (the other's bench did not start); E3 rests on 3 kills.
- No disk-fsync (B4), memory (B5) or old-read (B8) tests; no E1 B / E5 / E6 (checkpoints skipped).
- Missing graphs: disk usage over time (no CloudWatch disk metric; Prometheus was destroyed with the cluster), Grafana screenshots, and per-second S-B9 data from both loadgens.

## Charts (`aws/results/charts/`, made by `aws/report/charts_aws.py`)
| File | Shows |
|---|---|
| `01_capacity_b1_vs_sb1.png` | Confirmed vs offered load and p99: basic plateaus then collapses; scaled tracks offered to 60k/s |
| `02_cpu_per_machine_b1_vs_sb1.png` | CPU per machine (peak 1-min): basic node 58.5% (not the wall); scaled brokers 29.9–32.5%, controllers 4.4–7.1% |
| `03_tiering_in_vs_upload.png` | Data in vs S3 upload: basic's single uploader stuck at ~13 MB/s (B7); scaled uploads keep pace |
| `04_overload_b2_vs_sb2.png` | 26k/s overload: basic stopped at 170 s by the disk guard; scaled runs 180 s (loadgen-2's half) |
| `05_machine_loss_b9.png` | Basic machine stop: 233 s at zero, first write 20 s after restart, steady after 95 s |
| `06_controller_loss_b10_vs_sb10.png` | Controller stop (basic 55 s, scaled 60 s): basic writes drop to zero and fail; scaled flat |
| `07_e3_failover.png` | E3 per-second writes around 3 kills, and time to a new leader vs the team's local 6.46 s |
| `08_network_and_outages.png` | B3 bandwidth (113 vs 202 MB/s) and seconds with zero writes (233/48 vs 0/0) |

Per-run CloudWatch graphs (`cw-*.png`) stay in each run folder.
