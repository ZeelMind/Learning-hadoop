# Day 02 | Distributed systems and scalability

**2 December 2026 · Accelerated Week 1 of 12 · 90–120 minutes**

Original syllabus Weeks 1–2: monolithic versus distributed processing, locality and fault tolerance. Supplemental concepts: networking, stragglers, idempotency and cost.

> Reformatted study edition of the corresponding chat lesson. Interactive controls have been converted to static examples. Code is provided for practice; it has not been run in your workspace.

**Study plan:** theory and diagrams 45–60 min; labs and UI 30 min; reading, revision and assessment 15–30 min.

## 1. Distributed architecture
A distributed system consists of independent computing components coordinating over a network. Each machine has its own CPU, RAM, operating system and local storage. Remote data must be communicated, serialized and transferred. A monolithic application packages components together; a monolith may be replicated across servers, so monolithic and distributed are not exact opposites.

| Term | Meaning |
|---|---|
| Node / cluster | Participating machine / collection of nodes |
| Coordinator / worker | Organizes work / executes work |
| Process / thread | Running program / execution path |
| Partition / replica | Logical data portion / additional copy |
| Heartbeat / RPC | Responsiveness signal / remote procedure call |
| Serialization | Representation suitable for transfer |

```text
                   Spark driver
                  /      |      \
           Executor  Executor  Executor
               |         |         |
             tasks     tasks     tasks
                  distributed storage
Cluster manager allocates resources separately.
```
The cluster manager allocates resources, the driver plans and schedules, and executors execute tasks. Control plane refers generally to coordination and metadata; data plane refers to reading, transforming and writing. Executors do not normally send every row to the driver. A large collect() may overwhelm driver memory.

## 2. Concurrency and parallelism
Sequential execution completes operations one at a time. Concurrency allows overlapping progress, possibly by interleaving on one core. Parallelism executes work simultaneously on separate resources. Data parallelism applies the same operation to different partitions; task parallelism executes different operations concurrently. ADF parallel activities and Spark parallel tasks are different levels of parallelism.

## 3. Latency, throughput and bandwidth
Latency is the time for one operation, throughput is completed work per unit time, bandwidth is available transfer capacity. A system can have high throughput and high latency. At 1 Gbps, theoretical throughput is 125 MB/s (8 bits per byte). Moving 100 GB takes 800 seconds, or 13 min 20 sec, at perfect utilization. At 80% utilization it takes 1,000 seconds. At 5 Gbps and 80%, 200 seconds; at 10 Gbps, 100 seconds. These are decimal-unit models for a single bottleneck, not cluster benchmarks. Shuffle can involve network transfer, serialization, sorting and disk I/O.

## 4. Data locality
Three machines each contain 100 GB. A central filter would move 300 GB. Processing locally and retaining 1% could move only 3 GB of results instead. HDFS colocates storage and compute in many deployments; processing frameworks prefer nodes containing needed data.

| Spark locality | Interpretation |
|---|---|
| PROCESS_LOCAL | Available within executor process |
| NODE_LOCAL | On same machine |
| NO_PREF | No location preference |
| RACK_LOCAL | Within same rack |
| ANY | Another available location |

Locality is a preference, not a guarantee. Waiting too long for locality can reduce efficiency. ADLS and S3 separate storage from compute; remote reads are normal. File pruning, predicate pushdown, columnar storage, cache and appropriate file sizes reduce avoidable I/O.

## 5. Fault tolerance
Workers, executors, networks, disks, drivers and external dependencies can fail. Replication supplies extra copies; 2 TB with replication factor 3 requires 6 TB raw storage before overhead. Replication is not a backup: deletion or corruption can affect replicas. In cloud storage, provider-managed redundancy is different from HDFS replication.

If independent workers each have a hypothetical 1% failure probability during a job, probability of any worker failing = 1 − 0.99^N. At 10 workers this is 9.56%, at 100 it is 63.4%. This is not the probability of job failure because recovery is possible, and the assumptions are illustrative.

```text
Task 0 OK   Task 1 OK   Task 2 FAIL   Task 3 OK
                           |
                      retry attempt
                           |
                     task succeeds
                           |
                   dependent computation
```
Spark can retry tasks, reconstruct lost RDD partitions from lineage and rerun upstream shuffle stages if needed. Replication trades storage for resilience; recomputation trades compute; checkpointing trades I/O for recoverability. Heartbeats indicate responsiveness; missing heartbeats may be caused by congestion or garbage collection rather than permanent machine failure. Driver failure may require restarting the application.

## 6. Workload balancing and stragglers
Four partitions contain 25 GB each in the balanced case, versus 10, 10, 10 and 70 GB in the skewed case. With four slots and 1 GB/s each, ideal runtime is 25 vs 70 seconds. The latter averages only 100/(4×70) = 35.7% slot utilization. A straggler is a disproportionately slow task; skew, network, slow hardware and expensive records can all cause one.

![Synthetic partition sizes for equal total input.](day-02-skew.png)

Equal record counts do not necessarily imply equal work. Hash partitioning sends identical keys to the same destination; a hot key can create a very large shuffle partition. Simple sum/count can partially aggregate before shuffle, so skew does not always make every aggregation slow.

## 7. Runtime and compute consumption
| Workers | Runtime (min) | Worker-minutes |
|---:|---:|---:|
| 2 | 100 | 200 |
| 4 | 55 | 220 |
| 8 | 32 | 256 |
| 16 | 23 | 368 |
| 32 | 20 | 640 |

Synthetic values, not pricing. Doubling from 16 to 32 workers saves three minutes but consumes about 74% more worker-minutes. If an SLA is 40 minutes, eight workers may be the most efficient listed option.

## 8. Idempotency and retries
A payment write can succeed before the acknowledgement fails. Retrying an append can duplicate records. An idempotent operation can be repeated without additional unintended changes. Stable keys, deterministic upserts, transactional writes and batch identifiers help. In ADF/Databricks, a carefully designed Delta MERGE can help make a repeated batch safe. Use bounded retries for transient failures rather than retrying deterministic errors forever.

## 9. Spark UI and production diagnosis
Inspect task duration, shuffle read/write bytes, remote reads, fetch wait, GC time, disk spill and failed attempts. A stage with 199 of 200 tasks complete, median task time 18 seconds, longest 25 minutes, median shuffle read 200 MB and maximum 48 GB suggests workload imbalance (240× difference). Investigate hot keys and memory/spill before changing cluster size. AQE, broadcast of sufficiently small lookup data, early filtering or salting may help specific cases; later lessons cover these strategies.

## 10. Interview practice
- Why is distributed computing complex? Independent components communicate over networks and can fail separately.
- What distinguishes throughput from latency? Rate of completed work versus duration of one operation.
- How does lineage aid recovery? It records dependencies so lost partitions may be reconstructed.
- Why can scaling fail to fix skew? One hot partition may still be assigned to one task.
- How do you distinguish network from CPU bottlenecks? Compare utilization, fetch wait, remote reads, task duration and storage throughput.
- Why does idempotency matter? Retries should not duplicate or corrupt logical results.


## Practical labs

Run on a compatible Spark environment. Install PySpark matching your Python/Java environment for local practice; inside Databricks use the existing Spark session.

```python
# Local PySpark only; skip if spark already exists in Databricks.
from pyspark.sql import SparkSession
if "spark" not in globals():
    spark = SparkSession.builder.master("local[4]").appName("DataEngineeringMastery").getOrCreate()
print(spark.version)
```

### Lab 1 — Balanced and skewed datasets

```python
from pyspark.sql import functions as F
base = spark.range(0, 1_000_000, 1, 8)
balanced = base.withColumn("customer_id", F.col("id") % 100)
skewed = base.withColumn("customer_id", F.when(F.col("id") < 900_000, 0).otherwise((F.col("id") % 99)+1))
for data in [balanced, skewed]:
    data.groupBy("customer_id").count().orderBy(F.desc("count")).show(5)
```

**Expected / observations:** Expected balanced: 10000 per key. Skewed: key 0 has 900000, other keys 1010 or 1011.

### Lab 2 — Inspect shuffle partitions

```python
def partition_sizes(df):
    return (df.withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id").count().orderBy("partition_id"))
for data in [balanced, skewed]:
    shuffled = data.repartition(8, "customer_id")
    partition_sizes(shuffled).show()
    shuffled.explain("formatted")
```

**Expected / observations:** One skewed destination contains at least 900000 records. Balanced hashing is not perfectly even. Look for Exchange/hashpartitioning and compare actual task metrics.

### Lab 3 — Idempotent writes

```python
record = {"transaction_id": 101, "amount": 500}
transactions = []
for _ in range(2):
    transactions.append(record.copy())
print(sum(t["amount"] for t in transactions))
transactions = {}
for _ in range(2):
    transactions[record["transaction_id"]] = record.copy()
print(sum(t["amount"] for t in transactions.values()))
```

**Expected / observations:** Expected: 1000, then 500. This is a single-process model, not a transactional database implementation.

## Official reading links

- <https://spark.apache.org/docs/latest/cluster-overview.html>
- <https://spark.apache.org/docs/latest/rdd-programming-guide.html>
- <https://spark.apache.org/docs/latest/web-ui.html>
- <https://learn.microsoft.com/en-us/azure/architecture/patterns/retry>

These are official documentation paths from the lesson topics; links were not independently rechecked during this reformat. Use documentation matching your runtime.

## Revision

Concurrency is overlapping progress; parallelism is simultaneous execution. Latency is operation time; throughput is rate. 1 Gbps = 125 MB/s theoretical. Locality reduces movement. Replication, lineage and checkpointing support recovery. Stragglers can arise from skew, I/O or memory. Retry-safe writes are idempotent. Diagnose task distribution, shuffle and spill before scaling.

## Assessment

1. Distributed systems coordinate using?

   - A. Shared RAM always
   - B. Network communication

2. Who schedules Spark tasks?

   - A. Driver
   - B. ADLS

3. 1 Gbps equals?

   - A. 125 MB/s
   - B. 1000 MB/s

4. 60 GB at 100 MB/s takes?

   - A. 6 min
   - B. 10 min

5. Locality reduces?

   - A. Data movement
   - B. All failures

6. 2 TB at replication factor 3?

   - A. 2 TB
   - B. 6 TB

7. Parallel tasks 5,5,5,40 seconds: ideal stage?

   - A. 40
   - B. 55

8. Lineage allows?

   - A. Reconstruct partitions
   - B. Eliminate shuffle

9. Retry may duplicate which write?

   - A. Unconditional append
   - B. Deterministic replacement

10. One task reads 50 GB and others 200 MB: investigate?

   - A. Key distribution
   - B. Notebook theme


## Answer key

1. **B. Network communication** — Independent components exchange messages.
2. **A. Driver** — The driver coordinates tasks.
3. **A. 125 MB/s** — Divide bits by eight.
4. **B. 10 min** — 600 seconds.
5. **A. Data movement** — Compute closer to data.
6. **B. 6 TB** — Three copies.
7. **A. 40** — Wait for the slowest.
8. **A. Reconstruct partitions** — Dependencies permit recomputation.
9. **A. Unconditional append** — Append repeats records.
10. **A. Key distribution** — Possible skew.
