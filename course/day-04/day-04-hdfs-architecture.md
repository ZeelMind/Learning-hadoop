# Day 4: HDFS Architecture and Storage Internals

Suggested study time: **110 min**.

> Recreated study materials based on the original lesson post and official documentation. Not the original attachment.

## How the pieces fit

```text
Client --metadata request--> NameNode
Client <--block locations--- NameNode
Client <----- file bytes ----> DataNodes
```

## Mental model

The NameNode handles the filesystem namespace, permissions, file-to-block mapping and block locations. DataNodes store block bytes. Clients ask the NameNode for metadata and exchange the data directly with DataNodes.

## Blocks and capacity

For a 300 MiB file with 128 MiB blocks, logical blocks hold 128, 128 and 44 MiB. With replication factor three, nine replicas store 900 MiB of payload, excluding metadata and checksum overhead. The final block is not padded to 128 MiB for this estimate.

## Read and write paths

On a read, the client asks the NameNode for block locations, reads from a suitable DataNode and can switch replicas if necessary. On a write, the NameNode supplies targets; the client streams to the first DataNode, which forwards to the next, and acknowledgments flow back through the pipeline.

## Namespace durability

FsImage is a checkpoint of namespace metadata. Edit logs record changes since that checkpoint. Checkpointing combines them; it does not copy the content of the underlying data blocks.

## Small-file pressure

One thousand 1 MiB files typically represent a thousand filesystem entries and blocks; one 1,000 MiB file at 128 MiB per block has eight blocks. Even at the same payload size, the small-file design involves more file opens and metadata.

## Keep four concepts separate

An HDFS block is a distributed storage unit. A Spark input partition is a scheduled slice of work. A Parquet row group is an internal layout unit inside a file. A Delta data file is a physical file tracked by a table transaction log; these do not have a fixed one-to-one relationship.

## Investigate before changing anything

Compare file count and size distribution, listing/open latency, and Spark scan task metrics. Compact only if small files are a real bottleneck; keep partition pruning and your update pattern in mind.

## Practice

Open [the notebook](day-04-labs.ipynb), then try [the quiz](day-04-quiz.json) and [revision notes](day-04-revision.md). The Python simulations don’t require Spark. Cluster exercises are optional.

## Official references

- [HDFS user guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html)

- [Hadoop filesystem shell](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/FileSystemShell.html)

- [HDFS high availability](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

- [Spark Web UI](https://spark.apache.org/docs/latest/web-ui.html)

- [Azure Data Lake Storage overview](https://learn.microsoft.com/en-us/azure/storage/data-lake-storage/)
