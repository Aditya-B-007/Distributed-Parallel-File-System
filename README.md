# Distributed-Parallel-File-System

A user-space, POSIX-compliant parallel file system built for HPC clusters (deployed via Torque/Slurm) using node-local persistent storage. All files—including checkpoints, datasets, and application caches—are handled uniformly as standard POSIX files with single-copy storage (no replication).

---

## 1. Symmetric Cluster Architecture

Our architecture is a **symmetric, shared-nothing 8-node cluster** (`Nodes 0–7`) with no dedicated central metadata or monitor servers.

### One Daemon, Two Tasks (OSD and Metanode)
Every server (`Nodes 0–7`) runs the exact same storage daemon (Open to negotations if you want two) over its local disk and wears two roles depending on what is being accessed:
- **Data OSD (Object Storage Daemon)**: When a server stores or serves raw **file data chunks (stripes)**, it acts as a Target Data OSD.
- **Metanode**: When that *same* server stores or serves a **directory object** (filenames, file metadata, and lock tokens), it acts as the Metanode for that directory.

### Co-Located vs. External Clients
- **Cluster Nodes (`Nodes 0–7`)**: Each node runs both user applications (linked against `libpfs.so` / `pfs.h`) and the background storage daemon. A node can serve data to itself locally as well as to the other 7 nodes over the network.
- **External Clients**: A 9th machine (such as a login or visualization node) can also link `libpfs.so` and access the cluster with weight `0` in the Cluster Map—meaning it reads and writes across `Nodes 0–7` without storing any stripes itself.

### What the Client Library (`libpfs.so` / `pfs.h`) Does
Applications call standard POSIX functions (`open`, `read`, `write`, `stat`, `truncate`), and `libpfs.so` translates them into network operations using four local components:
1. **Local CRUSH Placement Lookup**: Computes which server holds a directory or file stripe using local math—eliminating central lookup queries.
2. **Signed Token Cache**: Stores cryptographic permission tokens (`PR`, `NBW`, `BW`, `PW`) granted by the Metanode so repeated operations do not require extra lock round-trips.
3. **Write-Back Cache & `client_write_id`**: Buffers outgoing writes in client RAM tagged with a local monotonic counter (`client_write_id = 1, 2, 3...`) until the target OSD confirms disk persistence.
4. **`GRACE` Lease Cache & HMAC Signing**: Tracks temporarily overloaded Placement Groups (`PGs`) to divert new writes, and signs every RPC with an HMAC (`sk`) for authenticity.

### Transport & Bootstrap
- **Static Bootstrap Config**: All participants initialize with an initial Cluster Map ($M_0$), their own secret key ($sk$), and peer public keys ($pk$).
- **Two-Tier Transport**: Thin internal RPC + bulk `Put`/`Get` interface supporting **TCP** (sockets / gRPC / Asio / Tokio) for local development and CI, and **RDMA** (UCX / libfabric / Mercury, testable locally via Soft-RoCE `rdma_rxe`) for low-latency cluster runs.

---

## 2. How Files Are Striped & Located in 1 Hop

### Fixed-Size Striping (No Network Call Needed)
Files are split into fixed-size chunks called **stripes** (e.g., `4 MB`), each stored as a local object on a single OSD. Because the stripe size is a known constant, the client calculates which stripe an offset belongs to via simple integer division in RAM:

$$\text{stripe\_number} = \left\lfloor \frac{\text{offset}}{\text{stripe\_size}} \right\rfloor, \qquad \text{stripe\_offset} = \text{offset} \bmod \text{stripe\_size}$$

### 1-Hop Deterministic CRUSH Placement
Instead of maintaining a central location table, every participant holds the same compact **Cluster Map ($M_e$)** listing active nodes and Placement Groups (`PGs`). Feeding an object ID and $M_e$ into the deterministic **CRUSH** hash function yields the exact same target OSD on every node in **1 network hop**:
- **Directory Lookup**: `CRUSH(parent_dir_id, M_e)` $\rightarrow$ **Metanode** storing that directory.
- **Data Stripe I/O**: `CRUSH(inode_id, stripe_id, M_e)` $\rightarrow$ `PG` $\rightarrow$ **Target Data OSD** (unless overridden by a `GRACE`-diverted `PG` entry in the file's metadata).

### Directory & Metadata Layout (No Inode Indirection)
- **Parent-Stored Directory Metadata**: A directory's *own* metadata (`mode`, `mtime`, `size`) is stored inside its **parent directory** object, allowing `stat()` on a directory to retrieve everything in one go.
- **Direct File Metadata Embedding**: Directory entries embed file metadata directly (`inode_id`, `mode`, `mtime`, `size`, and diverted `PG` mappings), respecting the POSIX ABI while avoiding a second network hop for separate inode lookups.

---

## 3. Core File Operations

### A. `open()` & Signed Per-Stripe Tokens
1. The client computes `CRUSH(parent_dir_id, M_e)` locally and sends `open(path)` to the **File Metanode**.
2. The Metanode verifies permissions, reads the directly embedded file metadata, and issues **cryptographically signed per-stripe write tokens** (`sk_meta`).
3. Target Data OSDs can later verify these signed tokens locally without contacting the Metanode on every write.

### B. `write()` & Two-Stage Journal Commit
1. **Buffered Write & Delegation**: The client buffers the write in local RAM with a local `client_write_id`, attaches the metadata delta (`size`, `mtime`), and signs a **delegation capability** (`sk_cli`) authorizing the Target Data OSD to commit metadata updates on its behalf.
2. **Cache Update, Journal Append & Write ACK**: The Target Data OSD verifies the signed token and delegation, updates both data and metadata in its RAM cache, appends `(client_write_id, client_id, mtime, size)` to its local write-ahead journal, and immediately sends a **Write ACK** back to the client (ensuring immediate read visibility in the OSD cache).
3. **Disk Flush & Early Client Buffer Release**: Once the OSD flushes the data to persistent storage, the data is on disk and the metadata delta is safely in the journal. The OSD immediately sends **`COMMIT(client_write_id)`** to the client, allowing the client to delete the write from its local RAM buffer.
4. **Metanode Commit & Journal Cleanup**: The OSD forwards `(size, mtime)` along with the signed token and delegation to the Metanode (no sequence number is needed; the Metanode simply retains `max(size, mtime)`). Once the Metanode replies with **`Metadata COMMIT`**, the OSD deletes the entry from its journal.

### C. Timestamp-Bounded `stat(path, S_t)`
Because active writers and OSDs buffer metadata updates in RAM before committing to the Metanode:
1. **Local Cache First**: The caller checks its own local client cache first so it always observes its own latest writes (ABI compliance).
2. **Bounded Query ($< S_t$)**: The Metanode queries active writers and target OSDs (identified via the per-stripe tokens it issued) for cached and journaled metadata older than the caller's timestamp cutoff $S_t$ (an approximate global cutoff), merging the maximum `(size, mtime)` **without revoking active write tokens**.
3. **Directory `stat()` Semantics**: Across all open files in a directory, standard POSIX `stat()` returns `size = 0` and `mtime = creation_time`, whereas our custom ABI extension returns `size = sum(child_file_sizes)` and `mtime = max(dir_creation, child_updates)`.

### D. Range-Scoped `truncate(path, new_size)`
1. **Range Lock**: The caller requests an exclusive **Blocking Write (`BW`)** lock scoped strictly to the byte range being extended or shrunk.
2. **Lightweight Revocation (`CANCELING`)**: Compatible locks remain untouched. Incompatible holders receive `CANCELING` and simply downgrade or release their token and reply `ACK` **without flushing RAM buffers** (uncommitted client buffers have not yet been written to the file system, and revoking the token blocks any subsequent writes to that range).
3. **Metanode Journaling**: The Metanode logs the `truncate` operation in its **own Metanode journal**, instructs target OSDs to deallocate trailing stripes (or zero-fill partial tail pages / extended holes), updates the embedded file metadata, and releases the `BW` lock.

---

## 4. Load Balancing via `GRACE` Period

To absorb hotspots without background data migration:
1. **Overload Hint**: When a write **extends a file** into a new stripe on an overloaded OSD (`PG_orig`), the OSD rejects the new allocation with **`STATUS_GRACE(ttl = T_grace, overloaded_PG = PG_orig)`** while continuing to serve existing stripes normally.
2. **PG Diversion**: The client caches the `GRACE` lease, redirects the extending write to an alternative Placement Group (`PG_diverted`), and records `PG_diverted` in the OSD journal and Metanode file metadata.
3. **1-Hop Reads**: Subsequent readers receive `{stripe -> PG_diverted}` in the file metadata on `open()` and read directly from `PG_diverted` in 1 hop.

---

## 5. Multi-Paxos Consistency & Failure Recovery

### PG Peer Monitoring & Multi-Paxos (`Nodes 0–2`)
- **Self-Monitoring Without Replicas**: Because stripes are single-copy, each OSD monitors the liveness of peers within its own Placement Groups (treating any normal RPC interaction as proof of aliveness).
- **Leader-Based Multi-Paxos**: `Node 0` serves as the **Paxos Leader** (holding a time lease so cluster map updates commit in 1 round-trip) and `Nodes 1–2` act as **Acceptors** (`2/3` majority), while `Nodes 3–7` act as **Learners**.
- **Coordinator Failover**: If `Node 0` crashes, its leader lease expires; `Node 1` runs Paxos Phase 1 (`Prepare` / `Promise`) to recover the latest accepted map $M_e$, becomes the new Leader, and commits $M_{e+1}$ marking `Node 0` as `DOWN`.
- **Lazy Client Synchronization**: Clients do not poll Paxos; whenever a client talks to any OSD, outdated map epochs are updated lazily via piggybacked $M_{e+1}$ replies.

### Single-Copy Crash Semantics
- **OSD Crash**: Paxos commits $M_{e+1}$ marking `OSD_i` as `DOWN`. Reads or writes targeting unreplicated stripes lost on `OSD_i` return an explicit **`-EIO`** error (preventing silent data corruption), while all other `PGs` across surviving nodes continue operating normally.
- **Client Crash Mid-Write**: Held SeqDLM tokens expire and are reclaimed. Writes already logged in an OSD's journal are preserved and reconciled via `(client_id, client_write_id)`, while unflushed writes still sitting solely in the crashed client's RAM are discarded.


## 6. Architectural Deep-Dive & Textbook Q&A

This section answers core design, protocol, and failure-handling questions across every layer of the file system.

---

### 6.1 Cluster Topology, Roles & Networking

#### Q1: Why use a "symmetric, shared-nothing" design instead of dedicated metadata and storage servers?
In a small-to-medium HPC allocation (such as an 8-node cluster), dedicating 2 or 3 nodes exclusively to metadata management and consensus leaves 25%–37% of your hardware idle during heavy data I/O. In a **symmetric, shared-nothing** architecture:
- Every node (`Nodes 0–7`) runs the exact same binary and contributes 100% of its local persistent storage to the global pool.
- Metadata load is distributed across all 8 nodes at the granularity of directories via CRUSH, eliminating single-server metadata bottlenecks.

#### Q2: How can one server act as both a Metanode and a Data OSD without conflicts?
"Metanode" and "Data OSD" are **logical roles**, not separate physical machines. Inside each node's storage daemon, objects are partitioned into two clean namespaces:
- **Directory Objects** (keyed by `dir_id`): Store directory entries and embedded child file metadata. When serving these, the node acts as a **Metanode**.
- **Data Stripe Objects** (keyed by `(inode_id, stripe_id)`): Store raw byte ranges of files. When serving these, the node acts as a **Target Data OSD**.
Because directory IDs and stripe object IDs are distinct keys in the local storage engine, a single node effortlessly serves metadata for `/exp/run1/` while simultaneously serving raw data stripes for `/exp/run2/output.bin`.

#### Q3: Why build a two-tier transport layer (TCP + RDMA) instead of using raw sockets everywhere?
HPC file systems face a tension between **portability/debuggability** and **cluster throughput**:
- **Tier 1 — TCP (Sockets / gRPC / Asio / Tokio)**: Works on any developer laptop, Docker container, or CI pipeline without specialized NIC hardware, making protocol verification and fault-injection testing straightforward.
- **Tier 2 — RDMA (UCX / libfabric / Mercury)**: Bypasses the OS kernel and avoids CPU memory copies during bulk stripe transfers (`Put`/`Get`) on InfiniBand or RoCE clusters. Using **Soft-RoCE (`rdma_rxe`)**, developers can even test RDMA code paths locally over standard Ethernet.

#### Q4: How does an external client interact with the cluster if it is not one of the 8 nodes?
An external machine (e.g., a login or post-processing node) links against `libpfs.so` and loads the same static bootstrap configuration (`M_0`, peer public keys `pk`, and its own secret key `sk_ext`), but is assigned **storage weight `0`** in the Cluster Map:
- Because its weight is `0`, CRUSH never maps any directory or stripe onto the external node.
- It executes the exact same 1-hop `open()`, `read()`, `write()`, `stat()`, and `truncate()` RPCs against `Nodes 0–7`, and receives Cluster Map updates ($M_e \rightarrow M_{e+1}$) lazily via piggybacked RPC replies.

---

### 6.2 Striping, CRUSH Placement & Metadata Layout

#### Q5: Why does CRUSH beat simple `hash(object_id) mod N` placement?
If you use `hash(oid) mod 8` and `Node 5` crashes (`N` changes from `8` to `7`), `hash(oid) mod 7` changes the destination of **almost every stripe in the entire cluster** (~87.5% of objects), forcing massive data movement.
**CRUSH** maps objects to **Placement Groups (`PGs`)**, and maps `PGs` to OSDs using pseudo-random weighted selection:
- When 1 of 8 nodes fails, only the `PGs` assigned to that specific node (~1/8th = 12.5% of the cluster) are affected; the other 7 nodes keep their existing stripes untouched without remapping.

#### Q6: Why is a directory's own metadata stored in its *parent* directory instead of on the directory's own Metanode?
Consider running `ls -l /project/data` or `stat("/project/data")`:
- If `/project/data`'s metadata (`mode`, `mtime`, `size`) lived on `CRUSH("/project/data")`, while its entry name `"data"` lived in `CRUSH("/project")`, resolving the directory would require **two separate Metanode hops**.
- By storing a child directory's metadata inside its **parent directory object**—and embedding each file's metadata directly inside its directory entry—a single read of the parent directory returns both the directory listing and all POSIX `stat` attributes in **one network hop** without extra inode indirection.

---

### 6.3 Write Path, Journaling & Security

#### Q7: Why are there *two* confirmations on a write (`Write ACK` and `COMMIT`)?
Separating `Write ACK` from `COMMIT` balances **low latency** with **safe client memory reclamation**:
1. **`Write ACK` (Fast Visibility)**: Sent immediately after the Target OSD verifies the signed token/delegation, updates its RAM cache, and appends the metadata delta to its journal. The application unblocks immediately, and any concurrent reader querying that OSD already sees the updated bytes in cache.
2. **`COMMIT(client_write_id)` (Safe Buffer Eviction)**: Sent once the OSD finishes flushing the data payload to persistent disk. Until this arrives, the client keeps the data in its local write-back RAM cache so it can retransmit if the OSD crashes before flushing. Once `COMMIT(client_write_id)` arrives, the data is durable on disk and the client safely deletes its local copy.

#### Q8: Why does the client need a "delegation signature" on writes?
When a client opens a file, the Metanode issues a **signed per-stripe token** authorizing *that client* to write to the file. However, during a write, the **Target Data OSD**—not the client—forwards `(size, mtime)` to the Metanode:
- Without delegation, a compromised or buggy OSD could arbitrarily alter a file's `size` or `mtime` at the Metanode.
- By attaching a lightweight client-signed capability (`delegation_sig = Sign_sk_cli(client_write_id, inode_id, osd_id, signed_token)`), the Target OSD proves to the Metanode: *"Client X explicitly authorized me to commit this metadata update on its behalf."*

#### Q9: Why does the Metanode not need `client_write_id` when committing metadata?
`client_write_id` is a per-client recovery counter used solely between a client and a Data OSD to track which buffered writes can be evicted or must be replayed after a crash. At the Metanode, file `size` and `mtime` are monotonically non-decreasing under standard appends/updates—so the Metanode simply applies `max(current_size, new_size)` and `max(current_mtime, new_mtime)`.

#### Q10: Why can the OSD delete its journal entry as soon as the Metanode replies `Metadata COMMIT`?
The OSD's write-ahead journal only exists to bridge the **crash window** between:
1. Flushing the data stripe to the OSD's local disk, and
2. Updating the file's `size` and `mtime` at the Metanode.
Once the Metanode confirms `Metadata COMMIT`, both the data (on the OSD's disk) and the metadata (on the Metanode) are durably persisted. The journal record has fulfilled its purpose and is immediately garbage-collected.

---

### 6.4 Concurrency Control, `stat()`, and `truncate()`

#### Q11: What are the four SeqDLM token modes (`PR`, `NBW`, `BW`, `PW`) and how do they interact?
SeqDLM manages byte-range locks so multiple clients can access non-overlapping (or compatible) regions of a file concurrently:

| Token Mode | Full Name | Purpose | Compatible With |
| :--- | :--- | :--- | :--- |
| **`PR`** | Protected Read | Allows cached client reads on a byte range. | `PR`, `NBW` |
| **`NBW`** | Non-Blocking Write | Allows concurrent shared writes (updates merged via `mtime`/`size`). | `PR`, `NBW` |
| **`BW`** | Blocking Write | Exclusive write access to a byte range (used by `truncate()`). | None (Exclusive) |
| **`PW`** | Protected Write | Exclusive write access that still permits concurrent `PR` readers. | `PR` |

#### Q12: Why does `stat()` use an approximate timestamp cutoff $S_t$ instead of locking the whole file?
In HPC workloads where hundreds of processes write to shared files simultaneously, revoking every writer's token just to run `stat()` or `ls -l` would stall the entire job. Instead:
- The caller attaches its local timestamp $S_t$ as an **approximate global cutoff**.
- The Metanode queries active writers (for cached updates $< S_t$) and target OSDs (for cached/journaled updates $< S_t$), merging them with the caller's own local cache.
- Active writers keep their `NBW` tokens uninterrupted, trading strict instantaneous global linearizability for stall-free metadata queries.

#### Q13: Why doesn't `truncate()` force other writers to flush their RAM caches during `CANCELING`?
1. **Unflushed client data is not yet committed**: Bytes still sitting exclusively inside Writer B's local client RAM have never been acknowledged by an OSD and are not yet part of the file's visible state.
2. **Token revocation blocks future stragglers**: When Writer B downgrades/releases its token on `CANCELING`, any subsequent attempt by Writer B to flush stale buffered writes to that truncated range is rejected by the OSD due to an invalid/revoked token.
3. **Metanode journaling ensures atomicity**: By logging `truncate` in the **Metanode's own journal** before instructing OSDs to delete trailing stripes or zero-fill partial tail pages, a crash mid-truncate can be cleanly replayed to completion upon recovery.

---

### 6.5 Load Balancing (`GRACE`) & Hotspots

#### Q14: Why does `GRACE` only divert *file-extending* writes and not reads/writes to existing stripes?
- **Existing stripes** already live on a specific OSD's local disk; diverting a write for stripe #2 to another OSD would create two conflicting versions of stripe #2 on two different servers.
- **File-extending writes** allocate brand-new stripes that do not exist anywhere yet. Diverting a brand-new stripe to `PG_diverted` avoids overloading the busy OSD while avoiding any background data migration or split-stripe state.

#### Q15: How does a later reader find a `GRACE`-diverted stripe without paying an extra network hop?
During the diverted write, the client/OSD attaches `{stripe_id -> PG_diverted}` to the metadata update committed at the Metanode. When any future reader calls `open()`, the Metanode returns the file's embedded metadata containing that override map—so the reader computes `CRUSH(PG_diverted, M_e)` locally and jumps directly to the diverted OSD in **1 hop**.

---

### 6.6 Consensus (Multi-Paxos) & Failure Matrix

#### Q16: Why do OSDs monitor peers by Placement Group (`PG`) instead of using replica heartbeats?
In replicated file systems (like standard Ceph), primary and secondary replicas of the same `PG` naturally exchange heartbeats during replication. Because our architecture uses **single-copy storage (no replicas)**:
- Each OSD periodically checks the liveness of peer OSDs sharing its active `PGs` (and treats any normal read/write RPC with a peer as an implicit heartbeat, avoiding redundant probe traffic).
- When a peer times out, the detecting OSD sends a failure report to the Paxos Leader (`Node 0`) to trigger a Cluster Map epoch transition ($M_e \rightarrow M_{e+1}$).

#### Q17: Complete Failure & Recovery Matrix

| Failure Scenario | Detection Mechanism | System Response & Consistency Guarantee |
| :--- | :--- | :--- |
| **Paxos Leader (`Node 0`) crashes** | Leader lease (`T_lease`) expires; `Node 1` detects missed heartbeats. | `Node 1` runs Paxos Phase 1 (`Prepare`/`Promise`), recovers $M_e$, becomes new Leader, and commits $M_{e+1}$ marking `Node 0` as `DOWN`. |
| **Data OSD (`OSD_i`) crashes** | PG peer monitor detects timeout; Paxos commits $M_{e+1}$. | Because storage is single-copy, stripes stored on `OSD_i` are lost; reads/writes to those stripes return an explicit **`-EIO`** (zero silent corruption), while surviving `PGs` continue unaffected. |
| **Metanode (`OSD_m`) crashes** | PG peer monitor detects timeout; Paxos commits $M_{e+1}$. | Directories mapped to `OSD_m` return `-EIO` until recovered; in-progress `truncate()` operations on surviving Metanodes replay cleanly from their local Metanode journals. |
| **Client crashes mid-write** | Held SeqDLM tokens expire after lease timeout. | Writes already in an OSD's journal are reconciled via `(client_id, client_write_id)` and preserved; unflushed writes sitting only in the dead client's RAM are lost. |
| **Network partition (e.g., 5 vs. 3 nodes)** | Nodes on the majority side (`>= 2/3` Paxos quorum) maintain leader lease. | Majority partition commits $M_{e+1}$ excluding unreachable nodes and continues I/O; minority partition loses quorum and freezes Cluster Map updates. |

---

## 7. End-to-End Worked Example (A File's Complete Lifecycle)

Assume a cluster with **8 nodes (`Nodes 0–7`)**, fixed **stripe size = `4 MB`**, and current Cluster Map **$M_1$**:

1. **Creating & Opening `/exp/run1/data.bin` (`inode_id = 42`)**:
   - Client calls `open("/exp/run1/data.bin", O_RDWR | O_CREAT)`.
   - Client computes `CRUSH("/exp/run1", M_1)` $\rightarrow$ **`Node 3`** (File Metanode).
   - `Node 3` creates the directory entry with embedded metadata (`size = 0`, `mtime = t_0`) and returns **signed per-stripe write tokens** (`sk_meta`).

2. **Writing `10 MB` of Data (Stripes 0, 1, and 2)**:
   - Client divides `10 MB` by `4 MB` locally:
     - **Stripe 0 (`0–4 MB`)**: `CRUSH(42, 0, M_1)` $\rightarrow$ `PG_10` $\rightarrow$ **`Node 1`**
     - **Stripe 1 (`4–8 MB`)**: `CRUSH(42, 1, M_1)` $\rightarrow$ `PG_24` $\rightarrow$ **`Node 6`**
     - **Stripe 2 (`8–10 MB`)**: `CRUSH(42, 2, M_1)` $\rightarrow$ `PG_07` $\rightarrow$ **`Node 4`**
   - Suppose `Node 4` is heavily loaded and returns **`STATUS_GRACE(ttl = 10s, overloaded_PG = PG_07)`**.
   - Client diverts Stripe 2 to `PG_19` (`Node 2`), attaches `(client_write_id = 3, size = 10 MB, mtime = t_1)` + `delegation_sig`, and sends it to `Node 2`.
   - `Node 2` caches the data, logs `(3, client_1, t_1, 10 MB, PG_19)` in its journal, sends **`Write ACK`**, flushes to disk, sends **`COMMIT(3)`** (client frees its RAM buffer), and commits `(size = 10 MB, mtime = t_1, stripe 2 -> PG_19)` to `Node 3` (Metanode), then deletes its journal entry.

3. **Querying File Size via `stat("/exp/run1/data.bin")`**:
   - Another client calls `stat()` with timestamp $S_t = t_2$.
   - `Node 3` checks its embedded metadata (`10 MB`) and queries active writers/target OSDs (`Nodes 1, 6, 2`) for any uncommitted updates $< t_2$, returning `size = 10 MB, mtime = t_1` without revoking tokens.

4. **Shrinking the File via `truncate("/exp/run1/data.bin", 6 MB)`**:
   - Client requests a **`BW` lock** on byte range `[6 MB, 10 MB]`.
   - `Node 3` revokes active tokens covering `[6 MB, 10 MB]` (`CANCELING` $\rightarrow$ writers drop tokens and `ACK` without flushing), logs `truncate(6 MB)` in `Node 3`'s Metanode journal, instructs `Node 2` to delete **Stripe 2 (`8–10 MB`)** and `Node 6` to zero-fill bytes `2–4 MB` of **Stripe 1 (`4–8 MB`)**, updates embedded size to `6 MB`, and releases `BW`.



TODO:

1) Separate stat and truncate
2) Separate all failure recovery
3) Missing: mkdir, rmdir, unlink, pfsclose, pfssycn, pfs_opendir (simply returns the full directory to the client), pfs_readdir (local, goto next entry), close removes from memory the read.
Missing failure for the others:
stat simply returns a failure if cannot reach all with query. Maybe there is a crash to handle first
if crash during -> op fail, must resend
truncate, read what we have there. If questions ask me
pfs_readdir once read full dir should not fail
also for close
pfs_opendir fails if timeout by response arrival (or metanode down, must retry if you want it)
unlink commited immediately not to lose it. 