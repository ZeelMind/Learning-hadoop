# Day 01 | Big Data fundamentals

**1 December 2026 · Accelerated Week 1 of 12 · 90–120 minutes**

Original syllabus Week 1 (pages 2–3). Understand why distributed computation exists and how CPU, memory, disk and network constrain a workload.

> Reformatted study edition of the corresponding chat lesson. Interactive controls have been converted to static examples. Code is provided for practice; it has not been run in your workspace.

**Study plan:** theory and diagrams 45–60 min; labs and UI 30 min; reading, revision and assessment 15–30 min.

## 1. Why Big Data exists
An e-commerce business may grow from 1 GB of daily data to 10 GB, 100 GB, 500 GB and ultimately 2 TB. It needs revenue reports, fraud detection and recommendations before business deadlines. If a daily pipeline takes 30 hours, its backlog grows. Big Data describes workloads whose volume, speed or complexity exceeds the practical capacity of conventional approaches; no universal size threshold exists.

| Five Vs | Meaning | Example |
|---|---|---|
| Volume | Amount | 2 TB/day |
| Velocity | Arrival rate | 50,000 events/s |
| Variety | Formats | CSV, JSON, Parquet, logs |
| Veracity | Quality | Duplicate IDs, invalid timestamps |
| Value | Business benefit | Fraud detection, revenue analysis |

## 2. Four computing resources
CPU executes comparisons, calculations, parsing and sorting. Cores permit simultaneous computation if software can use them. RAM holds working data, such as hash tables, sort buffers and cached partitions. A 100 GB dataset can potentially be processed using 16 GB RAM by streaming chunks or spilling intermediate data; dataset size and memory requirement are different. Disk provides persistent storage and temporary spill space. Network transfers data from remote storage and between executors during shuffle and broadcasts.

| Access type | Illustrative latency |
|---|---:|
| L1 cache | 1 ns |
| RAM | 100 ns |
| SSD | 100 microseconds |
| Remote request | 1 ms |
| Disk seek | 10 ms |

These are rough orders of magnitude, not measured benchmarks. Access pattern, device and caching matter.

A 1 TB dataset read at a sustained 200 MB/s takes 1,000,000 / 200 = 5,000 seconds (83.3 minutes) using decimal units. This exceeds a one-hour SLA even before processing. Reduce scans, improve algorithms or hardware, or distribute processing.

## 3. Scaling and distributed processing
Vertical scaling increases CPU/RAM/disk on one machine; horizontal scaling adds machines and divides work. Scaling out introduces coordination, network transfers, scheduling and partial failures. Distributed systems rely on partitioning, parallelism, coordination and fault tolerance.

```text
                 1 TB workload
       +---------+---------+---------+
       |         |         |         |
     250 GB    250 GB    250 GB    250 GB
     Worker 1  Worker 2  Worker 3  Worker 4
       +---------+---------+---------+
                  Result
```

This diagram is conceptual: real Spark workloads usually have many more partitions than workers. A partition is a logical portion of data, not a machine.

Consider twelve transactions with amounts 100 through 1200 in increments of 100. Three partitions contain four records each. Their partial sums are 1000, 2600 and 4200, yielding 7800. Sending partial aggregates instead of all raw records can reduce communication.

A cluster with four workers and eight available task slots each has 32 concurrent slots. With 128 tasks and equal duration, four waves are needed. Concurrent slots approximately equal available executor cores divided by cores required per task. Waves = ceiling(tasks / slots). For tasks lasting 10 seconds, this ideal stage takes 40 seconds. Actual durations, I/O and overhead vary. With 16 workers × 8 slots but only 32 tasks, 96 slots remain idle initially.

## 4. Limits to scaling: Amdahl's Law
For a 100-minute job, assume 90% of work is parallelizable and 10% sequential. Runtime with N processing units = 100 × (0.1 + 0.9/N). Speedup = 100/runtime. With 8 units, runtime is 21.25 min; with 64, 11.41 min. The theoretical maximum speedup approaches 10× even with infinitely many units. Real overhead may further limit improvement.

![Synthetic Amdahl's Law model; not a benchmark.](day-01-scaling.png)

## 5. Hadoop, Spark and Azure
Google's GFS and MapReduce research (2003–04) influenced Hadoop, which emerged in 2006. Spark research began in 2009 and became an Apache top-level project in 2014. Hadoop includes HDFS (storage), YARN (resources), MapReduce (processing), and Common (shared libraries). HDFS stores distributed blocks; the processing engine can exploit data locality. Traditional multi-job MapReduce often materializes intermediate output; Spark can pipeline compatible transformations and reuse cached data. Spark still uses disk and network.

Spark is a distributed execution engine, not a storage system or a complete managed data platform. Databricks provides a managed platform with Spark-compatible APIs, notebooks, compute, workflows and other services. Spark can use HDFS, ADLS or S3 and can operate with standalone, YARN or Kubernetes resource managers.

```text
Source databases / APIs
        |  ADF (ingestion and orchestration)
        v
ADLS Gen2 (durable files)
        |  parallel reads
        v
Databricks workers (distributed tasks)
        |  distributed writes
        v
Delta tables on ADLS
```

Storage and compute scale independently in this architecture. The driver coordinates execution; executors process tasks. Avoid bringing large datasets to the driver with collect().

## 6. Production diagnosis
A pipeline previously reads 100 GB in 20 minutes on four workers, now 400 GB in 95 minutes. Do not double the cluster automatically. Investigate CPU saturation, memory spill, idle slots, skew, shuffle, storage throttling and the physical plan. Larger compute only helps when the limiting resource and parallelism permit it.

## 7. Spark UI reading
On classic compute or local Spark, examine Jobs (actions), Stages (execution boundaries), Tasks (units of work), Executors (resources), SQL (physical plans), and Storage (cached data). Local Spark UI commonly starts at http://localhost:4040. An illustrative aggregation might have eight partial tasks and one final task; actual plan depends on runtime and optimization.

## 8. Interview practice
- Why can Spark process a dataset larger than RAM? It can process partitions incrementally and spill certain intermediate structures; success depends on the workload and storage.
- Why does doubling worker count not necessarily halve runtime? Serial work, scheduling, shuffle, skew and inadequate partitions limit speedup.
- What is the difference between partition, executor and task? A partition is data; a task is work; an executor is a process running tasks.
- What is Spark versus Databricks? A distributed computation engine versus a managed platform that integrates and extends it.


## Practical labs

Run on a compatible Spark environment. Install PySpark matching your Python/Java environment for local practice; inside Databricks use the existing Spark session.

```python
# Local PySpark only; skip if spark already exists in Databricks.
from pyspark.sql import SparkSession
if "spark" not in globals():
    spark = SparkSession.builder.master("local[4]").appName("DataEngineeringMastery").getOrCreate()
print(spark.version)
```

### Lab 1 — Inspect partitions

```python
from pyspark.sql import functions as F
df = spark.range(0, 20, 1, 4)
pdf = df.withColumn("partition_id", F.spark_partition_id())
pdf.orderBy("id").show(20)
pdf.groupBy("partition_id").count().orderBy("partition_id").show()
```

**Expected / observations:** Expected: partitions 0–3 contain five records each, with IDs 0–4, 5–9, 10–14, 15–19.

### Lab 2 — Observe lazy evaluation

```python
sales = (spark.range(0, 1_000_000, 1, 8)
    .withColumn("customer_id", F.col("id") % 1000)
    .withColumn("amount", (F.col("id") % 100) + 1))
result = sales.filter(F.col("amount") > 50).agg(
    F.count("*").alias("orders"), F.sum("amount").alias("total_sales"))
result.explain("formatted")
result.show()
```

**Expected / observations:** Expected: 500000 orders; total_sales = 37750000. Each group of 100 has 50 qualifying amounts averaging 75.5. Look for partial aggregation, exchange and final aggregation.

### Lab 3 — Measure parallelism

```python
import time
for partitions in [1, 4, 8, 16, 32, 64]:
    data = spark.range(0, 5_000_000, 1, partitions)
    start = time.perf_counter()
    total = data.agg(F.sum("id").alias("total")).collect()[0]["total"]
    print(partitions, round(time.perf_counter()-start, 3), total)
```

**Expected / observations:** Expected sum for every run: 12499997500000. Warm up and repeat three times; compare median times. Generated range measures computation and scheduling, not cloud storage throughput.

## Official reading links

- <https://spark.apache.org/docs/latest/cluster-overview.html>
- <https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html>
- <https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html>

These are official documentation paths from the lesson topics; links were not independently rechecked during this reformat. Use documentation matching your runtime.

## Revision

Five Vs; CPU computes, RAM holds working data, disk persists/spills, network moves data. Scale up vs scale out. Partition ≠ machine. Slots and waves determine ideal parallelism. Amdahl limits speedup. HDFS stores; YARN allocates; Spark computes. Diagnose before scaling.

## Assessment

1. Which V describes arrival speed?

   - A. Volume
   - B. Velocity
   - C. Variety

2. Increasing RAM on one machine is?

   - A. Horizontal
   - B. Vertical

3. 4 workers with 8 slots each have?

   - A. 8
   - B. 32
   - C. 128

4. 100 tasks and 32 slots require how many ideal waves?

   - A. 3
   - B. 4
   - C. 5

5. HDFS primarily provides?

   - A. Storage
   - B. SQL
   - C. Scheduling

6. Spark primarily provides?

   - A. Permanent storage
   - B. Computation

7. 10% serial fraction limits speedup to?

   - A. 2x
   - B. 10x
   - C. Unlimited

8. Which is an action?

   - A. filter
   - B. select
   - C. collect

9. Must all data fit in RAM?

   - A. Yes
   - B. No

10. 16 tasks, 64 slots: initial utilization?

   - A. 16%
   - B. 25%
   - C. 100%


## Answer key

1. **B. Velocity** — Velocity is arrival rate.
2. **B. Vertical** — Scale up.
3. **B. 32** — 4 × 8 = 32.
4. **B. 4** — Ceiling(100/32) = 4.
5. **A. Storage** — Distributed file storage.
6. **B. Computation** — Distributed computation.
7. **B. 10x** — 1/0.1 = 10.
8. **C. collect** — collect requests results.
9. **B. No** — Partitions and spill permit incremental processing.
10. **B. 25%** — 16/64 = 25%.
