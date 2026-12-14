Final Project: TierLog, A Distributed Log with Tiered Storage
Updated 3 hours ago by Viraj Sheth
Team Members: Viraj Sheth, Anurag Bheemappa Gnanamurthy, Jiayi Su

Our project, TierLog, is a Kafka-style replicated log with tiered storage, written in Go. Each partition is replicated to three brokers, and a write with acks=all is confirmed only once every in-sync replica has it. A 3-node Raft controller keeps the cluster metadata and picks a new leader from the in-sync replicas when a broker dies, and leader epochs stop an old leader from writing. Older segments move to S3-compatible storage (MinIO), are recorded in Raft, and only then are deleted locally, so recent data stays on fast disk while history lives cheaply in object storage. We ran eight experiments on a local Docker cluster, and the report is attached.

GitHub Repository: https://github.com/VirajSheth27/Tierlog
Experiment Report: https://github.com/VirajSheth27/Tierlog/blob/main/deliverables/3_Experiments_Report.pdf 

What we found: 

Correctness under failure: Across leader kills, network splits, broker replacement and crashes in the middle of tiering, the loss checker verified more than 4.4 million acknowledged acks=all records with zero lost. With acks=1, a leader crash lost 18 acknowledged records in 1 of 3 trials.
Failover: A new leader takes over in about 6.5 s after kill -9, and clients see about 8 s without successful writes. The 6 s heartbeat timeout sets most of it.
Storage cost against read speed: Tiering cut projected storage cost by 90%. The price is slower old reads: 36 to 45 ms per 1,000 records from object storage, against 3.2 ms from local disk.
Broker replacement: A broker with a wiped disk copied 83% less data (466 MB to 78 MB) and rejoined in 1.6 s instead of 4.1 s, because it only copies the recent local data.
Scaling: Going from 1 to 3 partitions doubled throughput (53.6k to 105k records/s). Beyond that, throughput fell, since every container shared one machine's CPU and disk.
Projects most like ours:

TIDE (Siyue Chen, Jingyu Zhang, Tian Lu, Jian Zhang) https://piazza.com/class/mtjky38bxxi60o/post/910 

Similar: Both use hashicorp/raft for a 3-node control plane, and both fence stale actors with an increasing number: their generation numbers, our leader epochs.

Different: Their Raft group replicates placement decisions. Ours holds only metadata, and the data itself replicates through leaders and followers, since running every record through Raft would be too slow.

What we learned: Their invariant checker polls every scheduler every 100 ms while the experiment runs. Our loss checker only reads everything back at the end, so it proves no acknowledged record was lost, but it could miss a temporary violation, such as a consumer briefly seeing data that wasn't fully replicated yet. Checking continuously during the run is a stronger design.

SkyReroute (Soham Santra, Ankit Baral) https://piazza.com/class/mtjky38bxxi60o/post/949

Similar: Both replicate state with a leader and followers, so one node failure loses nothing, and both re-elect a leader when a node dies. Both order competing events with Lamport-style counters and choose strong consistency where correctness matters, while accepting weaker guarantees elsewhere.

Different: Their key rule is "no seat sold twice," which is about ownership when many users compete for the same seat. Ours is "no acknowledged write lost," which is about durability when machines crash.

What we learned: Their waiting room limits how much traffic reaches the core during a surge. We have no admission control: at full load, a single partition's median latency rose to about 400 ms, because TierLog accepts everything and slows down instead of turning extra requests away. Our only safety valve is refusing acks=all writes when too few replicas are in sync. Limiting load at the front door would keep latency predictable.

Search Indexing System (Ankush Chowdhury, Kiet Nguyen, Zoya Arief) https://piazza.com/class/mtjky38bxxi60o/post/875

Similar: Both deliver at-least-once and count duplicates rather than claim exactly-once (our crash runs had 10–24 duplicates and 0 losses). Both reject stale writes with an increasing number: their version guard, our leader epochs.

Different: Their index is a derived copy, so if something goes wrong it can be rebuilt from the document store. Our log is the source of truth, so a lost record can never be recovered, which is why we replicate before acknowledging.

What we learned: They proved their bottleneck with resource measurements, showing the index database 96–98% busy while adding replicas made tail latency worse.