# Day 6: Quick revision

Recreated study materials based on the original lesson post and official documentation. Not the original attachment.

- **Why separate storage from compute?** They can scale independently.
- **Is ADLS a local worker disk?** No.
- **How much raw data is 400 GiB/day for 14 days?** 5,600 GiB.
- **What does HDFS RF=3 imply for that payload?** 16,800 GiB of replicas before overhead.
- **Should that multiplier be used for ADLS billing?** No; use the service's tier and pricing.
- **Which command lists HDFS files?** hdfs dfs -ls.
- **What does locality try to reduce?** Data movement or the cost of reaching the data.
- **What is the 24 GiB / 2 GiB per second floor?** 12 seconds, ignoring other costs.
- **One task has much more input and takes longer: what might that suggest?** Skew; confirm with task and partition metrics.
- **What three metrics help diagnose a slow Spark stage?** Examples: duration, input/shuffle bytes, records and spill.
