# Day 5: Quick revision

Recreated study materials based on the original lesson post and official documentation. Not the original attachment.

- **Why cross rack boundaries?** Reduce correlated replica loss.
- **Which way do write ACKs travel?** Back through the DataNode pipeline to the client.
- **Heartbeat or block report: which inventories blocks?** Block report.
- **What is under-replication?** Fewer healthy replicas than desired, but the block may still be readable.
- **Can HDFS recreate bytes if all replicas are gone?** No.
- **Why use checksums?** To detect corruption.
- **Does NameNode replication store user data blocks?** No, HA preserves access to namespace service.
- **What is a Standby NameNode for?** To take over when the Active fails.
- **Can a Spark task retry fix missing source data?** No.
- **Does RF=3 mean protection from every three failures?** No; placement and failure correlation matter.
