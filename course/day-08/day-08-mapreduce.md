# Day 8: MapReduce and Distributed Processing Internals

Suggested study time: **115 min**.

> Recreated study materials based on the posted lesson topics and official documentation. Not the original attachment.

## How the pieces fit

```text
Input splits -> map -> optional local combine -> shuffle/sort -> reduce
                                                  group by key
```

## One mental model

A mapper emits zero or more key–value pairs per record. The partitioner assigns each key to a reducer. The shuffle transports data, sorting/grouping lets each reducer receive all values for a key, and a reducer emits results.

## Walk through word count

Two input splits, 'red red blue' and 'blue green', yield red=2, blue=2, green=1. Local aggregation lowers emission count from five to four partial pairs in this example. The final result is unchanged.

## Local combination is not guaranteed

A Hadoop combiner may run zero or more times. Summing counts is safe because grouping does not change the result. To combine an average, carry (sum,count), not an average of averages without weights.

## Partitioning and skew

Keys assigned to the same reducer are not necessarily equal. A hot key can dominate one reducer even with a well-distributed hash. An illustrative 25/25/25/25M versus 10/10/10/70M comparison gives 25 versus 70 seconds at one million records/s per reducer, excluding all other work.

## Failure model

A failed worker task can be retried. The runtime can rerun work whose intermediate output is missing. That needs available source data; it is different from storage replica recovery.

## Spark translation

The mental model carries to wide operations like reduceByKey. Spark also builds a DAG for multiple transformations rather than requiring every pipeline to be a chain of separate MapReduce jobs. RDD practice requires compatible classic or local Spark; use DataFrame plans on Spark Connect-only environments.

## Investigate before tuning

Compare actual task duration, input rows, shuffle bytes and spill. If a hot key is the issue, consider pre-aggregation, a better partition strategy, or careful key salting with a final aggregation. Measure before and after.

## Practice

Open [the notebook](day-08-labs.ipynb), then try [the quiz](day-08-quiz.json) and [revision notes](day-08-revision.md). The two Python labs do not need a cluster.

## Official references

- [HDFS user guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html)

- [Hadoop filesystem shell](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/FileSystemShell.html)

- [HDFS high availability](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

- [Spark Web UI](https://spark.apache.org/docs/latest/web-ui.html)

- [Azure Data Lake Storage overview](https://learn.microsoft.com/en-us/azure/storage/data-lake-storage/)

- [Hadoop MapReduce tutorial](https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)

- [Spark 3.5.6 RDD programming guide](https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html)
