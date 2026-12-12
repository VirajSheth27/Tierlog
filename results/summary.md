# TierLog experiment results

## E1 Scaling

| Setup | records/s | MB/s | p50 ms | p99 ms |
|---|---|---|---|---|
| partitions = 1 | 53,611 | 54.9 | 402.5 | 676.7 |
| partitions = 3 | 105,131 | 107.7 | 181.5 | 391.9 |
| partitions = 6 | 89,984 | 92.1 | 169.4 | 841.0 |
| partitions = 12 | 65,280 | 66.8 | 278.9 | 757.9 |
| brokers = 1 | 205,033 | 210.0 | 58.5 | 382.9 |
| brokers = 3 | 135,943 | 139.2 | 91.8 | 576.6 |
| brokers = 6 | 135,406 | 138.7 | 80.9 | 570.0 |

## E2 Safe vs. fast

| acks | offered/s | acked/s | p50 ms | p99 ms |
|---|---|---|---|---|
| 1 | 2,000 | 2,000 | 4.0 | 28.2 |
| 1 | 5,000 | 5,000 | 4.1 | 45.9 |
| 1 | 10,000 | 10,000 | 3.9 | 45.6 |
| all | 2,000 | 2,000 | 5.0 | 24.1 |
| all | 5,000 | 5,000 | 4.5 | 27.4 |
| all | 10,000 | 10,000 | 4.3 | 29.9 |

Leader killed mid-run:

| acks | trial | loss checker |
|---|---|---|
| 1 | trial1 | PASS (0 lost / 199,995 acked, 0 dup) |
| 1 | trial2 | PASS (0 lost / 199,990 acked, 0 dup) |
| 1 | trial3 | FAIL (18 lost / 199,995 acked, 0 dup) |
| all | trial1 | PASS (0 lost / 199,995 acked, 0 dup) |
| all | trial2 | PASS (0 lost / 199,995 acked, 0 dup) |
| all | trial3 | PASS (0 lost / 199,995 acked, 10 dup) |

## E3 Crash recovery (session_timeout=6s)

| Metric | median | max |
|---|---|---|
| time to new leader (s) | 6.46 | 7.13 |
| client write outage, partition 0 (s) | 7.98 | 8.00 |
| restarted broker back in ISR (s) | 0.75 | 1.24 |

Loss checker: PASS (0 lost / 1,659,996 acked, 24 dup)

## E4 Network split

| trial | isolated | new leader after (s) | back in ISR after heal (s) |
|---|---|---|---|
| 1 | broker-3 | 7.96 | 2.03 |
| 2 | broker-1 | 7.86 | 2.04 |
| 3 | broker-3 | 7.98 | 0.04 |

Loss checker: PASS (0 lost / 599,998 acked, 14 dup)

## E5 Storage savings

Logical data written: 0.46 GB.

| | local disk GB | object storage GB | $/month per TB |
|---|---|---|---|
| tiering off | 1.41 | 0.00 | 244 |
| tiering on | 0.00 | 0.48 | 24 |

Local disk reduced by 100%; projected storage cost reduced by 90%.

## E6 Reading old data

| Read | first record p50 ms | 1,000 records p50 ms | p99 ms | MB/s |
|---|---|---|---|---|
| recent (local disk) | 2.87 | 3.17 | 11.19 | 327.7 |
| old, warm cache | 10.42 | 36.09 | 53.96 | 39.0 |
| old, cold (object storage) | 14.81 | 44.6 | 63.65 | 31.8 |

## E7 Replacing a broker

| | back in every ISR (s) | MB copied |
|---|---|---|
| tiering off | 4.1 | 466 |
| tiering on | 1.6 | 78 |

Loss checker after replacement: off PASS (0 lost / 449,995 acked, 0 dup); on PASS (0 lost / 524,990 acked, 0 dup)

## E8 Crash during a move

| round | crash point | broker | crashed | back in ISR (s; 0 = restarted before it was removed) |
|---|---|---|---|---|
| 1 | tiered.after-upload-before-index | 2 | yes | 0.0 |
| 1 | tiered.before-commit | 3 | yes | 0.0 |
| 1 | tiered.before-local-delete | 2 | yes | 0.0 |
| 2 | tiered.after-upload-before-index | 3 | yes | 0.0 |
| 2 | tiered.before-commit | 2 | yes | 0.0 |
| 2 | tiered.before-local-delete | 3 | yes | 0.0 |

Orphaned uploads cleaned up: 6; remote segments committed: 930; upload errors: 0.

Loss checker (reads through object storage): PASS (0 lost / 929,997 acked, 0 dup)
