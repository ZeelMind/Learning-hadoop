# Day 6: Cloud Architecture, Linux, HDFS Commands and Data Locality

Suggested study time: **120 min**.

> Recreated study materials based on the original lesson post and official documentation. Not the original attachment.

## How the pieces fit

```text
Classic: [Compute + HDFS blocks] <--> [Compute + HDFS blocks]
Cloud:   [Databricks compute workers] <--> [ADLS files]
```

## On-premises Hadoop

A classic deployment can co-locate DataNodes and processing workers. The scheduler may prefer reading a local or nearby replica, avoiding extra network transfers.

## Cloud separation

With ADLS and Databricks, storage and compute can scale separately. Object storage is remote from the compute workers. This helps elastic capacity, but file layout, requests, network bandwidth and regional placement still matter.

## Storage planning

If daily input is 400 GiB and retention is 14 days, raw retained payload is 5,600 GiB before compression or redundancy. On HDFS at RF=3 that would be 16,800 GiB of replica payload. Do not apply that multiplier to ADLS billing; use the service's redundancy tier and pricing model.

## Locality levels

Spark can prefer process-local, node-local, rack-local or any eligible placement when relevant. Cloud serverless may expose query plans and metrics rather than the classic Spark UI. Locality is not a synonym for a narrow transformation.

## Linux and HDFS commands

Local: pwd, ls -lh, du -sh and wc -l. HDFS: hdfs dfs -ls, hdfs dfs -du -h and hdfs dfs -cat. Start in an approved training directory. A local path, an HDFS path and an abfss URI are not interchangeable.

## Estimate the floor, not the runtime

For 24 GiB over an effective 2 GiB/s aggregate path, data transfer alone has a 12 second lower bound. Scheduling, requests, reads and CPU make observed wall time different.

## Reading Spark metrics

Start with the slow stage and compare task duration, input bytes, shuffle read/write and spill. One outlier with excess input suggests skew; broad slow scans may indicate layout, I/O, throttling or too many tiny files. Select a fix only after checking evidence.

## Practice

Open [the notebook](day-06-labs.ipynb), then try [the quiz](day-06-quiz.json) and [revision notes](day-06-revision.md). The Python simulations don’t require Spark. Cluster exercises are optional.

## Official references

- [HDFS user guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html)

- [Hadoop filesystem shell](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/FileSystemShell.html)

- [HDFS high availability](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

- [Spark Web UI](https://spark.apache.org/docs/latest/web-ui.html)

- [Azure Data Lake Storage overview](https://learn.microsoft.com/en-us/azure/storage/data-lake-storage/)
