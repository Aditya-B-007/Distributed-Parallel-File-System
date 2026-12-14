# Distributed-Parallel-File-System

A user-space parallel file system built to run on an HPC cluster via Slurm using node-local SSDs.

---

## Phase 1 Foundation

This is our starting point for the **18 December Design Talk and Design Document**.

---

### 1. Research Goal, Use Case & Hypothesis

- **Use Case**: **N-1 Checkpointing & Shared-File Parallel I/O** (`ior-hard` / `ior-shared-large`), where multiple processes write non-overlapping regions to one shared file.
- **Targets**:
  - **Shared-file writes (`ior-hard`)**: Reach a solid fraction of our `rpcbench` network ceiling across 4 nodes.
  - **Metadata (`mdtest-easy`)**: Hit a concrete kIOPS target on 4 nodes (we will set the exact number after running the `rpcbench` and FUSE passthrough baselines).
- **Research Question**:
  *If clients compute data server placement themselves and batch metadata updates until `fsync`/`close`, how much faster is shared-file checkpointing (`ior-hard`) compared to contacting a metadata server on every write? Instead of involving the metadata manager in every location lookup (as in PVFS, GPFS, and Ceph), we hand placement over to the clients and limit the metadata manager to strict lock enforcement, data placement cum arrangement and node load balancing.*
- **Hypothesis**:
  Letting clients calculate stripe placement deterministically and deferring size/mtime updates until `pfs_fsync` or `pfs_close` will cut metadata contention and let write throughput scale with the number of data servers.

---

### 2. Reference Papers & Flexible Design

We map our main decisions to the class papers. **Strong abstraction and clean interfaces are essential here**: every component (metadata, placement, locking, failure model, logging) must sit behind a clear interface so we can swap or add new algorithms later without rewriting the whole system.

| Area | Papers to Refer | Starting Idea (Swappable / Extensible) |
| :--- | :--- | :--- |
| **Metadata** | **Ceph** (OSDI '06), **PVFS** (CLUSTER '00) | Keep metadata off the data path. Start simple (single/partitioned MDS) and leave room to swap in another partitioning scheme. |
| **Placement & Striping** | **PVFS**, **Ceph (CRUSH)** | Client-side deterministic striping (e.g., round-robin or hash-based) so clients talk directly to data servers. |
| **Locking** | **GPFS** (FAST '02), **Chubby** (OSDI '06) | Skip heavy byte-range locking for non-overlapping writes; handle overlapping writes on the server. |
| **Consistency** | **Ceph**, **PVFS** | Close-to-open consistency (`pfs_close` / `pfs_fsync` flushes data and metadata). |
| **Failure Model** | **Chubby**, **Ceph** | Define clear behavior when a server dies during IOR (e.g., fail-fast with `-EIO`/`-ESTALE`). Kept modular so we can plug in a different recovery/fault algorithm later. |
| **Logging** | (need to look still !) | Per-node logs (`time node component req_id message`), behind a simple logger interface so we can easily add or change logging/tracing strategies. |

---

### 3. Transport
- **Transport**: Thin internal RPC + bulk `put`/`get` interface.
  - *First*: TCP (sockets / gRPC / `asio` / `tokio`) so everything works locally and in CI.
  - *Second*: RDMA (UCX, libfabric, or Mercury) for cluster performance, testable locally with Soft-RoCE (`rdma_rxe`).


Crush placement:

1) metanode does not contain HIS directory metadata! The parent does
By doing so, a stat can read all metadata inside in one go.
2) Design a directory memorization layout such that you respect ABI + if possible avoid inode indirection so that you can directly return file metadata in one go
3) There is no Durable/Cache policy, unless you want to implement two FS
4) A Kv cache is a file as the others. No specialty

High level system:

Each OSD monitors peers in PG and hands in a report in the usual system!
Say that since we have no replicas, in effect you have to check all by yourself
Add that you consider an interaction with said OSD as a confirmation of aliveness as an acceptor/leader

Write

1) The tokens must be signed
2) Also i would suggest to have the open as a separate diagram
3) Write has the metadata update associated to the write attached. Otherwise how does the other to journal know this?
Attach to the write the shared token.
4) Make it more clear that the SN is local to the client and not seqdlm one. This one is used in case you have a failure and you want to ask for the data back.
5) The journal entry is: ID of the write, ID of the client, Mtime, Size. You may argue if you feel confy that we may use mtime as an id in reality (ns version + second). Decide as you feel like
5) The ack is given back after the data+metadata manipulation in cache.
6) What the fuck is KS async / cache-mode caller? 
The write returns when the client has written something in its cache.
The ack just guarantees that except bananas scenarios where all go down, modification persists
Journal guarantees that he will come back to ask in case of failure and everything will work out if i have the data.
It is a design choiche which one we pick as an ack.
I am fine with both, althought I would go with the first as it gives the visibility guarantee which is one of the obj of a FS.
The other is more nieche.
6) NVMe? What the hell is it?
7) Mention that once you flush data, you can ALREADY COMMIT! The data is written and metadata is on journal in the worst case scenario (crash) -> the client can already delete the buffer containing the write
8) metadata delta does not need the SN. It is just a max after
9) Also the metadata delta attaches the shared write token so that the metanode can verify it. There needs to be a mechanism for the client to pass also the fact that it grants capability to do this in its name to the OSD but anyways.
10) There is no ack for metadata. Just commit -> allows you to delete entries in journal
11) To what does the commit refer to? We miss a mechanism for that :D. Think about a SN.
12) The commit notification has the write id, althought you can argue that mtime already does this job if two writes cannot have the same.

Stat

1) Stat must contain the last of my metadata updates in cache!
Otherwise we violate ABI
2) Explicitely say that you know who the target OSDs are since you given out a per-stripe token. Just an addition that avoids confusion on how you know who they are
3) You query also for cached on target!
4) Mention that guarantee is on everything below that timestamp that is considered a global cutoff (IT IS AN APPROXIMATION OF COURSE)
5) Just mention that the procedure must be done for all open files in the directory
6) Mention definition of mtime and size of a folder
7) Mention the alternative definition of mtime and size in the overleaf you get with another ABI extension we will provide


Truncate

1) Mention that BW is for the part you are truncating
2) NO! You are not always revoking in cancelling! You can do that only if compatible. Otherwise you must wait for them to come back
3) You do not need to flush anything. Just ack that you have downgraded/ given up the token.
4) Missing journaling of truncate! IT IS ON THE METANODE!
5) review from chat :D


Grace period

1) There is no command such as create new stripe.
It is just a write extending the file
2) You can skip all the write behaviour since it is a copy.
3) Just mention what we talked about in the mensa! The diverted target chooses a different PG, said PG is written down in the journal.
4) The exception includes now which PG



