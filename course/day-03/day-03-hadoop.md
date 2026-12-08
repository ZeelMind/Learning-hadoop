# Day 03 | Hadoop evolution and architecture

**3 December 2026 · Accelerated Week 1 of 12 · 90–120 minutes**

Original syllabus Weeks 1–3 and introductory Week 8: Hadoop components, HDFS, MapReduce and YARN. Supplemental resource-allocation and migration models.

> Reformatted study edition of the corresponding chat lesson. Interactive controls have been converted to static examples. Code is provided for practice; it has not been run in your workspace.

**Study plan:** theory and diagrams 45–60 min; labs and UI 30 min; reading, revision and assessment 15–30 min.

## 1. Motivation and evolution
A company generating 1 TB daily (clickstream 200 GB, logs 150 GB, transactions 100 GB, search 300 GB, other events 250 GB) produces roughly 365 TB annually. Traditional servers face storage and processing limits. Hadoop distributes both across ordinary machines and coordinates failure recovery. Google GFS (2003) and MapReduce (2004) influenced Hadoop's emergence in 2006. Spark research began in 2009. Hadoop 2/YARN (2013) separated resource management; Hadoop 3 (2017) added improvements including erasure coding. Cloud lakehouses increasingly separate compute and storage.

## 2. Four core components
| Component | Responsibility |
|---|---|
| HDFS | Distributed file storage |
| YARN | Cluster resource management |
| MapReduce | Distributed batch computation |
| Hadoop Common | Shared configuration, libraries, networking and utilities |

```text
MapReduce / Spark  (computation)
          | resource requests
YARN               (resource allocation)

HDFS               (durable file blocks)
Hadoop Common      (shared infrastructure)
Processing tasks access storage directly.
```
HDFS NameNode maintains namespace, permissions and block locations; DataNodes store and serve block contents. Clients transfer data directly with DataNodes, not through the NameNode. Example: blocks A/B/C with two replicas, node 1 holds A/B, node 2 B/C, node 3 A/C. A single node failure leaves all logical blocks available. We cover exact read/write paths in Day 4.

## 3. YARN internals
ResourceManager allocates resources globally according to scheduler policies and queues. NodeManager runs on each worker, launches and monitors containers, reports health. ApplicationMaster negotiates resources and coordinates a particular application. A container is a resource allocation (e.g. 4 vcores and 8 GB memory), not necessarily a Docker container.

```text
Client -> ResourceManager (scheduler)
             | launches initial allocation
             v
       ApplicationMaster -> requests containers
             |                 |
       NodeManager 1      NodeManager 2
       [task container]   [task container]
```
Four nodes each have 16 cores and 64 GB RAM; reserve 4 GB for infrastructure. A 4-core/16 GB container fits at most four by CPU, three by memory: min(4,3) = 3 per node, 12 total. At 8 GB per container, CPU limits capacity to four per node. Actual capacity also depends on ApplicationMaster overhead, scheduler increments, queues and competing workloads. This connects to executor sizing: larger processes may reduce concurrent task capacity.

## 4. Trace a MapReduce job
A client submits a job with input/output paths, mapper/reducer logic and resources. YARN starts the ApplicationMaster, which requests processing containers. InputFormat defines logical splits; each mapper processes a split. HDFS block is stored bytes; input split is logical work. Format and compression may change split boundaries. Mapper output is key/value pairs, optional combiner reduces locally, partitioner selects reducer, shuffle transfers intermediate records, sort/group organizes by key, reducer writes final results to HDFS. Intermediate map output typically resides on local storage, not HDFS. ResourceManager does not relay records.

| Split | Transactions |
|---|---|
| 1 | Delhi 100, Mumbai 200, Delhi 300, Pune 400 |
| 2 | Mumbai 500, Delhi 600, Pune 700, Mumbai 800 |
| 3 | Delhi 900, Pune 1000, Mumbai 1100, Pune 1200 |

| Local partial aggregate | Delhi | Mumbai | Pune |
|---|---:|---:|---:|
| Mapper 1 | 400 | 200 | 400 |
| Mapper 2 | 600 | 1300 | 700 |
| Mapper 3 | 900 | 1100 | 2200 |
| Final sum | 1900 | 2600 | 3300 |

```text
Mapper 1 ---- D:400  M:200   P:400 ---+
Mapper 2 ---- D:600  M:1300  P:700 ---+-- shuffle/group
Mapper 3 ---- D:900  M:1100  P:2200 --+
             |         |         |
        Delhi 1900 Mumbai 2600 Pune 3300
```
The total is 7800. This illustrates one logical reducer per key; actual partitioners may assign many keys to one reducer. Local combination reduces 12 records to 9 (25%). Combiners are optional and correctness must not depend on running once or at all. A distributed average must combine sums and counts rather than average averages.

## 5. Why local aggregation helps
100 million transactions, 100 cities, 100 splits, all keys present in every split: ideal local aggregation emits 100×100 = 10,000 records rather than 100 million. At 32 bytes each, this is 320 KB versus 3.2 GB, a 10,000× reduction (99.99%). Actual compression, serialized sizes and combiner execution vary. In Spark, reduceByKey and partial HashAggregate implement conceptually similar reductions.

## 6. Hadoop limitations and Spark
Traditional multi-job MapReduce often materializes output between jobs. Spark can pipeline compatible operations and reuse persisted datasets, though it still uses disk/network for shuffle, spill and output. A hypothetical five-iteration 100 GB workload assumes 100 s reads, 100 s writes and 40 s compute per iteration. MapReduce model = 5×240 = 1200 s. Spark model (read once, reuse in memory, final write) = 100+5×40+100 = 400 s. Not a benchmark; real iterative workloads may require additional shuffle, cache and writes.

![Synthetic runtime comparison under stated assumptions.](day-03-iterations.png)

| Hadoop MapReduce | Apache Spark |
|---|---|
| Map/reduce jobs | DAG execution |
| Intermediate materialization | Pipelining and optional persistence |
| Primarily batch | SQL, DataFrames, RDDs and more |
| Often HDFS/YARN | Multiple storage and resource managers |

Spark can replace MapReduce while retaining HDFS/YARN. Hadoop Common libraries may be present even without a running Hadoop cluster. Other ecosystem tools: Hive (SQL/metastore), HBase (wide-column database), Sqoop (legacy bulk ingestion), Flume (logs), Oozie (legacy scheduling), ZooKeeper (coordination). Prioritize HDFS, YARN, MapReduce fundamentals and Hive over legacy tool administration.

## 7. Azure comparison and migration
Traditional example: sources -> Sqoop -> HDFS -> YARN/MapReduce -> Hive. Modern example: sources -> ADF -> ADLS -> Databricks -> Delta. These are functional comparisons, not exact equivalents. Consider 20 Hadoop nodes each with 16 cores, 64 GB RAM, 8 TB raw disk. Totals: 320 cores, 1280 GB RAM, 160 TB raw. Replication 3 yields ideal logical storage 53.33 TB before overhead. Migrating to cloud does not require 20 Databricks workers; size compute by processing SLA, concurrency, CPU, memory, skew, shuffle and storage throughput, independently of storage capacity.

## 8. Spark UI investigation
After the RDD aggregation lab, inspect number of tasks, shuffle read/write records and bytes, task duration, locality and failed attempts. Conceptually a three-partition RDD has three map-side tasks, a shuffle boundary, then three reduce-side tasks. Actual stage IDs and metrics vary. With SQL, check for partial HashAggregate, Exchange and final HashAggregate; AQE and Photon can alter plans.

## 9. Interview practice
- NameNode vs ResourceManager: filesystem metadata vs cluster resource allocation.
- NodeManager vs ApplicationMaster: manages one node vs coordinates one application.
- Block vs split: physical storage abstraction vs logical processing input.
- Combiner: optional local aggregation reduces shuffle; must preserve correctness.
- Why Spark for iterative processing? It can reuse persisted data rather than materialize each job to durable storage.
- Does Spark need HDFS/YARN? No, other storage and resource managers are supported.
- YARN container vs executor: resource allocation vs application process.
- Why not match Hadoop worker count in cloud? Storage and compute can scale independently.


## Practical labs

Run on a compatible Spark environment. Install PySpark matching your Python/Java environment for local practice; inside Databricks use the existing Spark session.

```python
# Local PySpark only; skip if spark already exists in Databricks.
from pyspark.sql import SparkSession
if "spark" not in globals():
    spark = SparkSession.builder.master("local[4]").appName("DataEngineeringMastery").getOrCreate()
print(spark.version)
```

### Lab 1 — Simulate MapReduce in Python

```python
from collections import defaultdict
splits = [[("Delhi",100),("Mumbai",200),("Delhi",300),("Pune",400)],
          [("Mumbai",500),("Delhi",600),("Pune",700),("Mumbai",800)],
          [("Delhi",900),("Pune",1000),("Mumbai",1100),("Pune",1200)]]
def mapper(records):
    return [(city, amount) for city, amount in records]
def combiner(records):
    totals = defaultdict(int)
    for key, value in records: totals[key] += value
    return list(totals.items())
mapped = [mapper(s) for s in splits]
combined = [combiner(s) for s in mapped]
grouped = defaultdict(list)
for output in combined:
    for key, value in output: grouped[key].append(value)
print(dict(sorted((k,sum(v)) for k,v in grouped.items())))
print(sum(map(len,mapped)), sum(map(len,combined)))
```

**Expected / observations:** Expected: Delhi 1900, Mumbai 2600, Pune 3300; 12 records before, 9 after. This sequential program models logic, not a Hadoop cluster.

### Lab 2 — Compare RDD and DataFrame execution

```python
from pyspark.sql import functions as F
sc = spark.sparkContext
transactions = [record for split in splits for record in split]
rdd = sc.parallelize(transactions, 3)
print(rdd.getNumPartitions())
print(rdd.glom().collect())
totals = rdd.reduceByKey(lambda a,b: a+b, numPartitions=3)
print(sorted(totals.collect()))
print(totals.toDebugString().decode("utf-8"))
df = spark.createDataFrame(transactions, ["city","amount"])
result = df.groupBy("city").agg(F.sum("amount").alias("total_sales"))
result.orderBy("city").show()
result.explain("formatted")
```

**Expected / observations:** Expected totals match Lab 1. Use local or suitable classic compute for RDDs; serverless-only Spark Connect environments do not support these APIs. Small collect() is safe only because the example has 12 rows.

### Lab 3 — Inspect Hadoop libraries (optional classic/local only)

```python
print("Spark version:", spark.version)
sc = spark.sparkContext
print("Spark master:", sc.master)
print("Hadoop library version:", sc._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
conf = sc._jsc.hadoopConfiguration()
for key in ["fs.defaultFS","dfs.blocksize","dfs.replication","mapreduce.framework.name"]:
    print(key, "=", conf.get(key))
```

**Expected / observations:** Illustrative local values: file:///, 134217728, 3, local. Actual values may differ or be None. These internal JVM interfaces may be blocked. A configured replication factor is not proof that HDFS is running.

## Official reading links

- <https://hadoop.apache.org/docs/stable/>
- <https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html>
- <https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/YARN.html>
- <https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html>

These are official documentation paths from the lesson topics; links were not independently rechecked during this reformat. Use documentation matching your runtime.

## Revision

HDFS: NameNode metadata, DataNodes bytes. YARN: ResourceManager global, NodeManager local, ApplicationMaster per application, container allocation. Map -> optional combine -> partition/shuffle/sort -> reduce. Blocks ≠ splits. Spark pipelines and caches but still uses disk/network. Logical storage ≈ raw/replication. Size cloud compute by workload, not legacy node count.

## Assessment

1. Distributed file storage?

   - A. YARN
   - B. HDFS

2. Cluster-wide resource allocation?

   - A. NameNode
   - B. ResourceManager

3. Application-specific coordination?

   - A. ApplicationMaster
   - B. DataNode

4. 16 cores, 60 GB, containers of 4 cores/16 GB: capacity?

   - A. 3
   - B. 4

5. Combiner purpose?

   - A. Local aggregation
   - B. Replication

6. Combiner always runs exactly once?

   - A. Yes
   - B. No

7. Block vs split?

   - A. Same always
   - B. Storage vs processing

8. Spark iterative advantage?

   - A. No disks
   - B. Reuse persisted data

9. 120 TB raw, replication 3: logical capacity?

   - A. 40 TB
   - B. 120 TB

10. Spark requires HDFS and YARN?

   - A. Yes
   - B. No

11. 100 mappers × 100 keys after combining?

   - A. 1000
   - B. 10000

12. Operator resembling combiner?

   - A. Exchange
   - B. Partial HashAggregate


## Answer key

1. **B. HDFS** — HDFS stores blocks.
2. **B. ResourceManager** — ResourceManager allocates resources.
3. **A. ApplicationMaster** — ApplicationMaster manages an application.
4. **A. 3** — Memory limits to three.
5. **A. Local aggregation** — Reduce shuffle volume.
6. **B. No** — Optional execution.
7. **B. Storage vs processing** — Separate abstractions.
8. **B. Reuse persisted data** — Can avoid repeated materialization.
9. **A. 40 TB** — 120/3.
10. **B. No** — Other deployments supported.
11. **B. 10000** — 100×100.
12. **B. Partial HashAggregate** — Partial aggregation combines locally.
