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



