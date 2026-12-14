# Scaled findings — AWS, 2026-12-14

V2 experimental: AWS deployment, not part of the submitted results.

Setup: **3 controllers + 4 brokers + 2 loadgens = 9 × t3.micro.** The plan's 6 brokers (11 instances) could not run:
Learner Lab shut down the 10th and 11th instances at launch (`Client.UserInitiatedShutdown`), leaving exactly 9 running.
Same loadgens, same `bench` topic (12 partitions, RF 1, acks=all, 1 KB) as basic for capacity tests; `bench-r3` (RF 3) for failure tests.
Every run is VALID (max loadgen CPU ≤ 50%).

| Re-test | Basic | Scaled | Verdict |
|---|---|---|---|
| Smoke (RF 3) | PASS (RF 1) | PASS: 1,000/s, p99 15.5 ms, 0 failed; 3 leaders per broker, every ISR full | — |
| **S-B1** capacity | Plateau ≈ 20k/s, collapse above (disk full) | **60k/s fully acked** at the highest step (p99 45 ms, 0 skipped); per-broker CPU ≈ 30–32% vs 58.5% | ✅ Resolved (≥ 3× capacity; scaled limit not reached) |
| **B7** tiering lag | 1 uploader ≈ 13 MB/s → disk 99% | 4 uploaders × ≈ 12.8 MB/s ≈ 51 MB/s aggregate | ✅ Reduced (4×); per-broker upload ceiling unchanged |
| **S-B2** overload 26k/s | Disk > 80% after ~170 s, run stopped | 3 min fully acked, p99 18.4 ms, 0 skipped, disk guard never tripped | ✅ Resolved |
| **S-B3** network (64 KB) | ≈ 113 MB/s | ≈ 202 MB/s (1.8×); loadgens sent ≈ 133 MB/s each, so likely loadgen-limited | ✅ Improved |
| **S-B9** machine loss (RF 3) | 233 s of zero throughput | **0 s** at zero; min 210/s vs 5,000/s baseline; every partition paused 5.7–7.5 s (from loadgen-1's `acked.csv`; loadgen-2's bench did not start in this run) | ✅ Resolved |
| **S-B11** recovery | 20 s (machine reboot) | ≈ 7.5 s (failover, no reboot) | ✅ Resolved |
| **S-B10** controller loss | 48/55 s zero acks, 30,351 failed | Raft leader stopped 60 s: new leader elected (c3), **0/60 s** at zero, 0 failed, p99 ≈ 40 ms | ✅ Resolved |
| **E3** (team, 3 kills, 3 brokers) | — | new leader median **7.26 s** (max 8.73 s), rejoin ≈ 19–20 s, 209,998 acked, 0 failed | Team local median 6.46 s |

Not run (checkpoints CP-S1/CP-S2 skipped): S-B4, S-B5, S-B7 (as its own test), S-B8, E1 B, E5/E6, E3 kills 4–5.

Harness problems met and fixed during the session (not TierLog bugs):
- `/tmp` on Amazon Linux 2023 is RAM-backed; the bench's per-record `acked.csv` there exhausted loadgen memory. Output now goes to `~/runs`.
- Benches ran inside multiplexed SSH sessions and died when a session dropped; they now run detached (`setsid nohup`) and are polled.
- The S-B9 and first S-B10 attempts lost bench output to these issues; S-B10 was re-run cleanly, S-B9 is reported from `acked.csv`.
