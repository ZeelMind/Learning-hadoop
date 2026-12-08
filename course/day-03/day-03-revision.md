# Day 3 — Quick revision

HDFS: NameNode metadata, DataNodes bytes. YARN: ResourceManager global, NodeManager local, ApplicationMaster per application, container allocation. Map -> optional combine -> partition/shuffle/sort -> reduce. Blocks ≠ splits. Spark pipelines and caches but still uses disk/network. Logical storage ≈ raw/replication. Size cloud compute by workload, not legacy node count.
