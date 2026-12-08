# Day 7: Quick revision

Recreated study materials based on the posted lesson topics and official documentation. Not the original attachment.

- **What is a partition?** A logical slice of work or data, depending on context.
- **Why use integer cents?** To avoid binary floating-point rounding in the sums.
- **How much raw data is retained?** 18,000 GiB.
- **How much HDFS replica payload is needed?** 54,000 GiB before overhead.
- **What is the evenly distributed per-worker estimate?** 4,500 GiB before headroom.
- **Does the NameNode hold retail file bytes?** No, DataNodes hold block payloads.
- **What is an under-replicated block?** A readable block below its desired replica count.
- **Can Spark retry restore permanently missing source bytes?** No.
- **Why do a local partial aggregation?** To reduce records sent in a shuffle when there are repeated keys.
- **What audit should reconcile row counts?** Input equals accepted plus rejected.
- **Why size ADLS separately from compute?** Storage and processing can scale independently.
- **What could identify a straggler?** One task has unusually high duration and corresponding excess input or shuffle bytes.
