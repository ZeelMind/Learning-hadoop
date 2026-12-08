# Day 7: Week 1 Integrated Revision and Practical Assessment

Suggested study time: **120 min**.

> Recreated study materials based on the posted lesson topics and official documentation. Not the original attachment.

## How the pieces fit

```text
Retail CSV -> Validate -> Aggregate by store -> Check totals
             |                              |
             +-> Quarantine bad rows        +-> Compare Spark plan
```

## Project brief

You are building daily store totals. Keep accepted sales, rejected rows and an audit count. Start with the provided synthetic data. Check correctness before optimizing throughput.

## Capacity exercise

600 GiB/day for 30 days is 18,000 GiB of raw input. HDFS with three replicas needs 54,000 GiB, about 52.73 TiB, before overhead. Across twelve workers, perfectly even placement would average 4,500 GiB of replica payload per worker; allow headroom for skew, maintenance, growth and intermediate files.

## Model the failure domains

Simulate a DataNode outage and a two-rack outage. A failed node may make some blocks under-replicated but still readable. A missing block has zero reachable replicas. Keep those states separate in alerts.

## Validate and aggregate

Validate the schema and values, quarantine invalid rows with reasons, and aggregate cents as integers. Verify input count equals good plus rejected, and accepted cents equal the sum of store totals. Include the audit counts alongside the output.

## Read the Spark plan

For a distributed groupBy, look for partial/final aggregation and an exchange that redistributes by store. Compare actual task counts and inputs in Spark UI or Query Profile. An exchange is not automatically the dominant cost.

## Translate to cloud

ADLS and compute can scale separately. Size retained logical data, writes, reads and transaction volumes; use the storage redundancy and price rules instead of applying the HDFS 3x multiplier to cloud billing.

## Exit criterion

Explain the recovery path for a lost data replica, a failed Spark task and a permanently missing source file. Record one performance hypothesis and the evidence that would support it.

## Practice

Open [the notebook](day-07-labs.ipynb), then try [the quiz](day-07-quiz.json) and [revision notes](day-07-revision.md). The two Python labs do not need a cluster.

## Official references

- [HDFS user guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html)

- [Hadoop filesystem shell](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/FileSystemShell.html)

- [HDFS high availability](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

- [Spark Web UI](https://spark.apache.org/docs/latest/web-ui.html)

- [Azure Data Lake Storage overview](https://learn.microsoft.com/en-us/azure/storage/data-lake-storage/)

- [Hadoop MapReduce tutorial](https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)

- [Spark 3.5.6 RDD programming guide](https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html)
