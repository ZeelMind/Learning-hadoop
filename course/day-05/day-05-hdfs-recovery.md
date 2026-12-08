# Day 5: HDFS Replication and Fault Tolerance

Suggested study time: **110 min**.

> Recreated study materials based on the original lesson post and official documentation. Not the original attachment.

## How the pieces fit

```text
Client --packets--> DN1 --> DN2 --> DN3
Client <-- ACK ---- DN1 <-- DN2 <-- DN3
NameNode: detects missing replicas and coordinates repair
```

## Replica placement and racks

Replicas supply redundant copies. Rack awareness places copies across failure domains so a rack outage need not remove every replica. The configured policy and cluster topology determine exact placement.

## Write pipeline

A client sends packets to the first DataNode, then subsequent nodes forward them. Acknowledgments return through the pipeline. Pipeline failure can trigger client-side reconstruction and resend of unacknowledged data, subject to configuration.

## Heartbeats and block reports

A heartbeat reports that a DataNode is alive and conveys status. Block reports inventory stored blocks. The NameNode tracks replica health, schedules replacements for under-replicated blocks, and does not itself copy the payload.

## Corruption and recovery

Clients can validate checksums and read from a different replica when data is damaged. Corruption detection does not by itself guarantee recovery: at least one healthy copy must survive.

## NameNode high availability

Active/Standby NameNodes address a namespace service failure separately from block replication. In a typical quorum journal setup, the Standby follows shared edit logs; failover must avoid two Active writers.

## HDFS recovery versus Spark retry

HDFS recovers a readable storage replica. Spark can retry a failed computation task and recompute lost intermediate partitions. A task retry cannot restore input bytes that are gone from every replica.

## Worked example

With blocks A and B each replicated three times, losing one host may leave two readable replicas per block. Service can continue, but the desired replica count is not restored until copies are created on healthy nodes. Monitor missing and under-replicated blocks separately.

## Practice

Open [the notebook](day-05-labs.ipynb), then try [the quiz](day-05-quiz.json) and [revision notes](day-05-revision.md). The Python simulations don’t require Spark. Cluster exercises are optional.

## Official references

- [HDFS user guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html)

- [Hadoop filesystem shell](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/FileSystemShell.html)

- [HDFS high availability](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

- [Spark Web UI](https://spark.apache.org/docs/latest/web-ui.html)

- [Azure Data Lake Storage overview](https://learn.microsoft.com/en-us/azure/storage/data-lake-storage/)
