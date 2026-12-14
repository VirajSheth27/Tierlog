# Basic (1-node monolith) findings — AWS, 2026-12-14

V2 experimental: AWS deployment, not part of the submitted results.

Setup: 1 × t3.micro `node-1` (1 controller + 1 broker, Unlimited CPU, 8 GB gp3), 2 × t3.micro loadgens (R/2 each),
Amazon S3 for tiered storage via the patched IAM login. Topic `bench`: 12 partitions, RF 1, acks=all, 1 KB records unless noted.
Every run is VALID (max loadgen CPU ≤ 54%). Evidence per run: `verdict.txt`, `steps.csv`/`run.log`, bench output,
`cloudwatch.csv`, `peaks.txt`, `cw-*.png`, node logs.

| Test | Bottleneck | Result | Evidence |
|---|---|---|---|
| Smoke | — | PASS: 59,999/59,999 acked at 1k/s, p99 14 ms, `verify` found all; 120 segment files reached S3 (IAM login works) | command output in this session (run by hand on loadgen-1; no file saved) |
| **B1** capacity | Wall = **tiering → disk**, not CPU | Offered 10k/20k → fully acked; 40k → 20.0k; 60k → 25.7k (burst); 80k → 2.9k; 100k → 7.2k with p99 28.8 s. Sustained C ≈ **20k rec/s (≈ 20 MB/s)** | `B1/*/steps.csv`; node CPU peak 58.5%, NetworkIn 86.6 MB/s, EBS write 61.8 MB/s, **NetworkOut (S3 upload) 13.3 MB/s** |
| **B7** tiering lag (caught by B1/B2) | One uploader ≈ 13 MB/s | Local data grew to 6.2 GB; disk hit **99%**; broker logged `flush failed` / `segment commit failed` → throughput collapse | `B1/*/disk-full-evidence.txt` |
| **B2** overload (26k = 1.3 × C) | Disk exhaustion from B7 | Broker accepted 26k/s (no client back-pressure; loadgen-2 log: 13.0k/s, its half; loadgen-1's log was lost, CloudWatch shows it sending ≈14 MB/s) but the disk passed 80% after ~170 s and the guard stopped the run | `B2/*/verdict.txt`; NetworkIn 28.6 MB/s vs NetworkOut 13.2 MB/s |
| **B3** network (64 KB) | Burst network ceiling | ≈ **113 MB/s** acked for 40 s (t3.micro burst; sustained baseline is far lower), node CPU 16.8% | `B3/*/peaks.txt` |
| **B9** machine loss | Single point of failure | `ec2 stop-instances` under 10k/s: **233 s of zero throughput** on every partition | `B9/*/events.txt`, `verdict.txt` |
| **B11** recovery | Reboot path | **20 s** from `start-instances` to the first ack, but throughput only steady **95 s** after start (first 10-s run at ≥ 80% of the 10k/s baseline; short bursts at +20, +50 and +78 s before that) | `B9/*/verdict.txt` |
| **B10** controller loss | Single controller | Controller stopped **55 s**: **48 of 55 s with zero acks**, 30,351 failed writes, broker process still running (writes reach zero from the 7th second after the stop; session timeout 6 s) | `B10/*/verdict.txt` |

Not run (checkpoint CP-B skipped): B4 disk fsync, B5 memory, B8 old reads.

Problems met and fixed during the session (not TierLog bugs):
- A closed-loop probe (`--rate 0`, 4 producers, 20k in flight) hung loadgen-2; B1 was re-run with capped offered-rate steps.
- 64 KB × 2,000 in flight hung loadgen-1 (1 GB RAM, also runs Prometheus + Grafana); B3 was re-run with 200 in flight.
- Learner Lab's SCP denies `s3:GetBucketObjectLockConfiguration`, so buckets are created by `aws/scripts/bucket.sh`, not Terraform.
