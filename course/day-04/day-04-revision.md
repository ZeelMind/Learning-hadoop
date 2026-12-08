# Day 4: Quick revision

Recreated study materials based on the original lesson post and official documentation. Not the original attachment.

- **Who maintains the HDFS namespace?** The NameNode.
- **Who stores block bytes?** DataNodes.
- **How many 128 MiB blocks does 300 MiB require?** Three: 128, 128 and 44 MiB.
- **How much replica payload at RF=3?** 900 MiB, excluding overhead.
- **Is the last block necessarily full?** No.
- **What is FsImage?** A checkpoint of namespace metadata.
- **What do edit logs contain?** Namespace operations since a checkpoint.
- **Why can small files cause pressure?** They multiply metadata entries, file opens and planning work.
- **Does the client stream file bytes through the NameNode?** No, through DataNodes.
- **Is a Spark partition an HDFS block?** No; it is a unit of processing.
