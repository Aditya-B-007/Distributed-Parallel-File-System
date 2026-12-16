# Distributed-Parallel-File-System

A user-space, POSIX-compliant parallel file system built for HPC clusters (deployed via Torque/Slurm) using node-local persistent storage. All files—including checkpoints, datasets, and application caches—are handled uniformly as standard POSIX files with single-copy storage (no replication).

---

## Diagram Index (`diagrams/`)

Each core operation in this document pairs a normal execution flow with its corresponding failure-recovery model:

| Subsystem / Operation | Normal Flow Diagram | Failure & Recovery Diagram |
| :--- | :--- | :--- |
| **System Architecture** | `HighLevelSystemArchitecture.puml` | `PaxosBasedConsistency.puml` |
| **CRUSH & Metadata Layout** | `CRUSH_Placement.puml` | — |
| **File Open & Tokens** | `OpenAndTokenAcquisition.puml` | — |
| **Buffered Write & Journal** | `WriteAndJournalCommit.puml` | `WriteFailureRecovery.puml` |
| **`stat()` Metadata Query** | `Stat.puml` | *(Handled inline in `Stat.puml`)* |
| **`truncate()` Serialization** | `Truncate.puml` | `TruncateFailureRecovery.puml` |
| **Namespace & Lifecycle Ops** | `DirectoryAndLifecycleOps.puml` | *(Handled inline in `DirectoryAndLifecycleOps.puml`)* |
| **Hotspot Load Balancing** | `GRACE_Period_and_LoadBalancing.puml` | — |

---

## 1. Symmetric Cluster Architecture

Our architecture is a **symmetric, shared-nothing 8-node cluster** (`Nodes 0–7`) with no dedicated central metadata or monitor servers.

### One Daemon, Two Tasks (OSD and Metanode)
Every server (`Nodes 0–7`) runs the exact same storage daemon over its local disk (open to splitting into two separate daemons if desired) and performs two roles depending on what is being accessed:
- **Data OSD (Object Storage Daemon)**: When a server stores or serves raw **file data chunks (stripes)**, it acts as a Target Data OSD.
- **Metanode**: When that *same* server stores or serves a **directory object** (filenames, embedded file metadata, and lock tokens), it acts as the Metanode for that directory.

### Co-Located vs. External Clients
- **Cluster Nodes (`Nodes 0–7`)**: Each node runs both user applications (linked against `libpfs.so` / `pfs.h`) and the background storage daemon. A node can serve data to itself locally as well as to the other 7 nodes over the network.
- **External Clients**: A 9th machine (such as a login or visualization node) can also link `libpfs.so` and access the cluster with weight `0` in the Cluster Map—meaning it reads and writes across `Nodes 0–7` without storing any stripes itself.

### What the Client Library (`libpfs.so` / `pfs.h`) Does
Applications call standard POSIX functions (`open`, `read`, `write`, `stat`, `truncate`, `mkdir`, `unlink`, etc.), and `libpfs.so` translates them into network operations using four local components:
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

## 3. Core File & Namespace Operations

### A. `open()` & Signed Per-Stripe Tokens (`OpenAndTokenAcquisition.puml`)
1. The client computes `CRUSH(parent_dir_id, M_e)` locally and sends `open(path)` to the **File Metanode**.
2. The Metanode verifies permissions, reads the directly embedded file metadata, and issues **cryptographically signed per-stripe write tokens** (`sk_meta`).
3. Target Data OSDs verify these signed tokens locally without contacting the Metanode on every write, and the client knows which OSD owns each stripe directly from its per-stripe tokens.

### B. `write()` & Two-Stage Journal Commit (`WriteAndJournalCommit.puml`)
1. **Buffered Write & Delegation**: The client buffers the write in local RAM with a local `client_write_id`, attaches the metadata delta (`size`, `mtime`), and signs a **delegation capability** (`sk_cli`) authorizing the Target Data OSD to commit metadata updates on its behalf.
2. **Cache Update, Journal Append & Write ACK**: The Target Data OSD verifies the signed token and delegation, updates both data and metadata in its RAM cache, appends `(client_write_id, client_id, mtime, size)` to its local write-ahead journal, and immediately sends a **Write ACK** back to the client.
   - *Guarantees*: Ensures immediate read visibility in the OSD cache and—absent a client crash—correct write ordering. Because the metadata delta is now journaled on the Target OSD, the client may already discard its local copy of the metadata delta.
3. **Disk Flush & Early Client Buffer Release**: Once the OSD flushes the data to persistent storage, the data is on disk and the metadata delta is safely in the journal. The OSD immediately sends **`COMMIT(client_write_id)`** to the client, allowing the client to delete the raw data buffer from its local RAM.
4. **Metanode Commit & Journal Cleanup**: The OSD forwards `(size, mtime)` along with the signed token and delegation to the Metanode (no sequence number is needed; the Metanode simply retains `max(size, mtime)`). Once the Metanode replies with **`Metadata COMMIT`**, the OSD deletes the entry from its journal.

### C. Timestamp-Bounded `stat(path, S_t)` (`Stat.puml`)
Because active writers and OSDs buffer metadata updates in RAM before committing to the Metanode:
1. **Local Cache First**: The caller checks its own local client cache first so it always observes its own latest writes (ABI compliance).
2. **Bounded Query ($< S_t$)**: For all open files in the target directory, the Metanode identifies target OSDs via issued per-stripe tokens and queries both active writers (for cached updates $< S_t$) and target OSDs (for cached and journaled metadata $< S_t$), using $S_t$ as an approximate global cutoff.
3. **Merge & Directory Semantics**: Active write tokens remain intact. Standard POSIX `stat()` returns `size = 0` and `mtime = creation_time` for directories, whereas our custom ABI extension returns `size = sum(child_file_sizes)` and `mtime = max(dir_creation, child_updates)`.
4. **Failure Rule**: If any queried writer or target OSD is unreachable or times out, `stat()` returns an error (`-EIO` / `-ETIMEDOUT`) because the $< S_t$ cutoff cannot be verified across all participants.

### D. Sequence-Serialized `truncate(path, new_size)` (`Truncate.puml`)
1. **Identify OSDs & Revoke Conflicting Tokens**: The Metanode identifies all OSDs involved in the file via issued locks, tracks per-OSD sequence numbers ($\mu_i$), and revokes conflicting tokens (`Read`, `PW`, and conflicting `Write` tokens via `CANCELING`).
   - *Special `BW`-to-write-holes lock*: Non-revocable once granted (at most downgradable to `NBW`), controlled directly by the Metanode as token issuer. Conflicting holders release/downgrade and reply `ACK` **without flushing RAM buffers**.
2. **Metanode Journaling**: The Metanode appends `TRUNCATE(new_size, mtime, \mu_i)` to its own journal before dispatching execution RPCs.
3. **Target OSD Execution (`EXTEND` vs. `SHRINK`)**:
   - **Extend (`new_size > old_size`)**: If a higher-SN write already exists on the affected page, the OSD writes zeros to the remaining part of that page; otherwise, it leaves a logical hole (zero-filled on read).
   - **Shrink (`new_size < old_size`)**: If a higher-SN write exists, the OSD writes zeros to the remaining part of the affected page; otherwise, trailing stripes become holes, except on the final page where `EOF` is set and trailing bytes are zeroed.
4. **All-OSD Commit Barrier**: The Metanode waits for `COMMIT` from **all involved OSDs** before releasing the special `BW` locks, clearing its journal entry, and returning `truncate() COMMIT` to the client (Metanode journaling alone is insufficient if the Metanode crashes before all OSDs apply the change).

### E. Namespace & Lifecycle Operations (`DirectoryAndLifecycleOps.puml`)
- **`mkdir(path)` / `rmdir(path)`**: Sent directly to the parent/target Metanode to create or remove a directory object. Fails with `-ETIMEDOUT` / `-EIO` if the Metanode is down or times out (client retries).
- **`unlink(path)`**: **Committed immediately** on the Metanode to prevent namespace/data inconsistency, followed by stripe deallocation on target Data OSDs. Fails if the Metanode is unreachable before commit (client retries).
- **`pfs_opendir(dir_path)`**: Fetches the **entire directory snapshot** in one RPC into client RAM. Fails if a timeout occurs before response arrival or if the Metanode is down (client retries).
- **`pfs_readdir(dir)`**: Operates **100% locally in client RAM** by advancing a cursor to the next directory entry—once `pfs_opendir()` succeeds, `pfs_readdir()` cannot fail over the network.
- **`pfs_sync(fd)`**: Flushes any remaining dirty client write buffers to Target OSDs and waits for `COMMIT(client_write_id)`.
- **`pfs_close(fd / dir)`**: Frees cached read/directory buffers and releases local state in client memory (local cleanup—does not fail).

---

## 4. Load Balancing via `GRACE` Period (`GRACE_Period_and_LoadBalancing.puml`)

To absorb hotspots without background data migration:
1. **Overload Exception on Stripe Creation**: When a write creates a new stripe (extending a file) on an overloaded OSD (`PG_orig`), the OSD rejects the allocation with **`STATUS_GRACE(ttl = T_grace, overloaded_PG = PG_orig)`** while continuing to serve existing stripes normally.
2. **PG Diversion & Journal Recording**: The client caches the `GRACE` lease for `PG_orig`, selects an alternative Placement Group (`PG_diverted`) where the overloaded OSD is not present, and sends the write there. The diverted OSD records `PG_diverted` in its journal alongside the write metadata and forwards `{stripe -> PG_diverted}` to the Metanode.
3. **Commit Ordering & 1-Hop Reads**: The diverted OSD returns `Write ACK / COMMIT` to the client **only after `Metadata COMMIT`** from the Metanode, ensuring any subsequent reader opening the file sees `{stripe -> PG_diverted}` and reads directly from `PG_diverted` in 1 hop.

---

## 5. Failure Model & Per-Operation Crash Recovery

Unlike ccPFS—which provides no server recovery and assumes the entire HPC job restarts from scratch after a crash—our system defines explicit, per-operation recovery semantics over **single-copy storage** (no data replication).

### 5.1 Fault Assumptions & Scope Boundaries
- **Node Crash-Stop & Crash-Reboot**: Individual OSDs/Metanodes or clients may crash mid-operation and either remain permanently offline or reboot with their local persistent storage and write-ahead journals intact.
- **Transient Network Delays & Stale Epochs**: RPCs may experience temporary timeouts or arrive at a node holding a newer Cluster Map epoch ($M_{e+1}$).
- **Single-Copy Data Availability Trade-Off**: Because stripes are stored on a single OSD without replicas, permanent loss of an OSD renders its stored stripes unavailable. Rather than returning stale or silent garbage, the file system surfaces an explicit **`-EIO`** error on affected stripes while keeping all surviving Placement Groups (`PGs`) operational.
- **Scope Boundary**: Simultaneous multi-PG failures are outside the tested fault model; concurrent outages across multiple PGs leave affected stripes unrecoverable until nodes return.

---

### 5.2 Cluster Map Consensus & Node Failure Detection (`PaxosBasedConsistency.puml`)
Every client and server relies on a consistent **Cluster Map ($M_e$)** so local CRUSH calculations agree on which nodes are alive:
1. **Self-Monitoring by Placement Group (PG)**: Because there are no replica peers exchanging replication heartbeats, each OSD monitors peer OSDs sharing its active `PGs` and treats any normal read/write RPC interaction as implicit proof of aliveness.
2. **Leader-Based Multi-Paxos (`Nodes 0–2`)**: `Node 0` acts as the **Paxos Leader** (holding a time lease $T_{\text{lease}}$ so map updates commit in one round-trip) and `Nodes 1–2` act as **Acceptors** (`2/3` quorum), while `Nodes 3–7` act as **Learners**. When a PG peer times out, the detecting OSD reports the failure to `Node 0`, which commits $M_{e+1}$ marking the failed node `DOWN`.
3. **Leader Failover**: If `Node 0` itself crashes, its leader lease expires; `Node 1` runs Paxos Phase 1 (`Prepare` / `Promise`) to recover the latest accepted map $M_e$, assumes leadership, and commits $M_{e+1}$ marking `Node 0` as `DOWN`.
4. **Lazy Client Epoch Synchronization**: Clients never poll Paxos. Whenever a client sends an RPC with an outdated epoch ($e < e+1$), the contacted OSD piggybacks $M_{e+1}$ onto its reply so the client updates its local CRUSH map and retries immediately.

---

### 5.3 Per-Operation Failure & Recovery Flows

#### 1. `open()` Failure Recovery (`openFailureRecovery.puml`)
When `open(path, flags)` is sent to `CRUSH(parent_dir_id, M_e)` and times out or fails:
- **Stale Cluster Map ($M_e < M_{e+1}$)**: If a peer replies with a newer map $M_{e+1}$, the client updates its local CRUSH ring, recomputes `CRUSH(parent_dir_id, M_{e+1})`, and retries `open()`.
- **Transient Timeout / Metanode Reboot**: Because directory objects and embedded file metadata are persisted on disk, if `OSD_m` is still `UP` (or reboots quickly), the client retries `open(path)` and receives its embedded metadata and signed per-stripe tokens.
- **Permanent Metanode Crash**: Once Paxos commits $M_{e+1}$ marking `OSD_m` as `DOWN`, the single-copy directory object hosted on `OSD_m` is unavailable, and `open()` returns **`-EIO`** to the application while directories on surviving nodes remain unaffected.

#### 2. `read()` Failure Recovery (`readFailureRecovery.puml`)
When a cache-miss `read()` sends a Bulk `Get` RPC to Target Data `OSD_i` and fails:
- **Stale Cluster Map ($M_e < M_{e+1}$)**: The client applies the piggybacked map $M_{e+1}$, resolves the current target OSD (or `PG_diverted` override), and retries the Bulk `Get`.
- **Transient Delay / OSD Reboot**: If `OSD_i` remains `UP` in $M_e$ or reboots, the client retries the `read()` RPC and retrieves the stripe from `OSD_i`'s storage.
- **Permanent Data OSD Crash**: Once Paxos commits $M_{e+1}$ marking `OSD_i` as `DOWN`, any unreplicated stripe stored on `OSD_i` is lost; `read()` immediately returns **`-EIO`** (preventing silent data corruption), while reads to stripes on surviving OSDs continue normally.

#### 3. `write()` Failure & OSD Reboot Recovery (`WriteFailureRecovery.puml`)
Write failures are handled across three distinct scenarios:
- **Permanent OSD Failure (No Reboot)**: Paxos commits $M_{e+1}$ marking `OSD_i` as `DOWN`; subsequent writes targeting lost stripes on `OSD_i` fail explicitly with **`-EIO`**.
- **Client Crash Mid-Write**: Held SeqDLM tokens expire after their lease timeout. Writes already appended to an OSD's journal are preserved and reconciled via `(client_id, client_write_id)`, whereas unflushed writes still sitting solely in the crashed client's RAM are lost.
- **OSD Crash Mid-Write & Reboot (Sequential Journal Recovery)**: Upon reboot, `OSD_i` scans its write-ahead journal entries sequentially via `(client_id, client_write_id)`:
  1. **Unjournaled Write**: No journal entry exists on disk and no `Write ACK` was ever sent to the client $\rightarrow$ **`FAILURE`** (write is lost; client must retry).
  2. **Journaled Write**: For each journaled entry, `OSD_i` contacts the originating client to request write-back of the buffered data:
     - *Client responds*: `OSD_i` receives the write-back payload, flushes it to persistent storage, and asynchronously commits `(size, mtime)` to the Metanode $\rightarrow$ **`SUCCESS`** (data and metadata are consistent).
     - *Client does not respond (timeout)*: If `OSD_i` had already flushed the data payload to disk before crashing, the asynchronous Metanode update completes $\rightarrow$ **`SUCCESS`**; if the data was not yet flushed to disk, only the metadata delta is reconciled $\rightarrow$ **`BEST EFFORT`** (metadata adjusted, unpersisted data lost).

#### 4. `stat()` Failure Handling (`stat.puml`)
Because `stat(path, S_t)` aggregates cached and journaled metadata deltas below the approximate global cutoff $S_t$ across all active writers and per-stripe target OSDs:
- If **all** queried writers and target OSDs respond, the Metanode merges `max(size, mtime) < S_t` and returns the bounded `stat()` result.
- If **any** queried writer or target OSD times out or is unreachable, the Metanode cannot guarantee that a larger `size` or `mtime` prior to $S_t$ was not missed—so `stat()` returns an explicit error (**`-EIO` / `-ETIMEDOUT`**) rather than silently returning stale metadata.

#### 5. `truncate()` Failure & Recovery (`truncateFailureRecovery.puml`)
`truncate(path, new_size)` is serialized by the Metanode using per-OSD sequence numbers ($\mu_i$), a range-scoped `BW` lock, and a **Metanode-side journal**:
- **Client or Involved OSD Timeout Before All COMMITs**: Because the Metanode requires `COMMIT` from *every* involved OSD before returning to the caller, any timeout or crash prior to full completion fails the operation (**`-EIO` / `-ETIMEDOUT`**), and the client must resend `truncate()`.
- **Metanode Crash & Reboot**: On startup, the Metanode inspects its local journal:
  - If the `TRUNCATE(new_size, mtime, \mu_i)` record is present, the Metanode **replays** the truncate RPCs across all involved OSDs until all commit, then releases the special `BW` locks and clears the journal entry.
  - If the crash occurred before journaling `TRUNCATE`, the operation was never committed and the client resends `truncate()`.

#### 6. Namespace & Lifecycle Operation Failures (`directoriesAndLifecycleOps.puml`)
- **`mkdir()`, `rmdir()`, `unlink()`**: Mutate the directory object directly on the Metanode (`unlink` commits immediately to prevent namespace/data loss, followed by OSD stripe deallocation). If the Metanode times out or is down before committing, the RPC fails (`-ETIMEDOUT` / `-EIO`) and the client retries.
- **`pfs_opendir()` vs. `pfs_readdir()`**: `pfs_opendir()` fetches the entire directory snapshot in one RPC; if a timeout occurs before response arrival or the Metanode is down, it fails and the client retries. Once `pfs_opendir()` succeeds, `pfs_readdir()` advances a local cursor in client RAM and cannot fail over the network.
- **`pfs_sync()` vs. `pfs_close()`**: `pfs_sync(fd)` flushes remaining dirty client buffers to Target OSDs (failing with `-EIO` / `-ETIMEDOUT` if an OSD is unreachable), whereas `pfs_close(fd / dir)` performs purely local memory/buffer cleanup in client RAM and never fails.

---

### 5.4 Complete Failure & Recovery Summary Matrix

| Operation / Component | Failure Event | Recovery Mechanism & Outcome |
| :--- | :--- | :--- |
| **Paxos Leader (`Node 0`)** | Leader crashes; lease `T_lease` expires | `Node 1` runs Paxos Phase 1 (`Prepare`/`Promise`), recovers $M_e$, becomes Leader, and commits $M_{e+1}$ (`Node 0 = DOWN`). |
| **`open()`** | Stale map, Metanode timeout, or crash | Piggybacked $M_{e+1}$ retry; retry on reboot; **`-EIO`** if single-copy Metanode is permanently `DOWN`. |
| **`read()`** | Stale map, OSD timeout, or permanent crash | Piggybacked $M_{e+1}$ retry; retry on transient delay; **`-EIO`** on lost single-copy stripes (zero silent corruption). |
| **`write()` (OSD permanent crash)** | PG peer monitor timeout $\rightarrow$ Paxos $M_{e+1}$ | Stripes on crashed `OSD_i` are lost $\rightarrow$ explicit **`-EIO`**; surviving `PGs` continue unaffected. |
| **`write()` (OSD crash & reboot)** | Sequential journal scan via `(client_id, client_write_id)` | Unjournaled $\rightarrow$ **`FAILURE`** (retry). Journaled $\rightarrow$ client write-back or prior flush yields **`SUCCESS`**; timeout without flush yields **`BEST EFFORT`**. |
| **`write()` (Client crash)** | Client disconnects mid-write | Tokens expire; journaled writes preserved on OSDs; unflushed client RAM buffers discarded. |
| **`stat(path, S_t)`** | Active writer or target OSD unreachable | Returns **`-EIO` / `-ETIMEDOUT`** rather than violating the $< S_t$ cutoff guarantee. |
| **`truncate()`** | OSD timeout or Metanode crash mid-op | OSD timeout $\rightarrow$ op fails, client resends. Metanode reboot $\rightarrow$ replays journaled `TRUNCATE(..., \mu_i)` across OSDs. |
| **`mkdir` / `rmdir` / `unlink` / `opendir`** | Metanode unreachable or response timeout | Fails with **`-ETIMEDOUT` / `-EIO`**; client retries (`unlink` commits immediately once reached). |
| **`pfs_readdir` / `pfs_close`** | Any network state after `opendir` / `open` | Executes 100% locally in client RAM; cannot fail over the network. |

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
Because directory IDs and stripe object IDs are distinct keys in the local storage engine, a single node serves metadata for `/exp/run1/` while simultaneously serving raw data stripes for `/exp/run2/output.bin`.

#### Q3: Why build a two-tier transport layer (TCP + RDMA) instead of using raw sockets everywhere?
HPC file systems balance **portability/debuggability** against **cluster throughput**:
- **Tier 1 — TCP (Sockets / gRPC / Asio / Tokio)**: Works on any developer laptop, container, or CI pipeline without specialized NIC hardware, making protocol verification and fault-injection testing straightforward.
- **Tier 2 — RDMA (UCX / libfabric / Mercury)**: Bypasses the OS kernel and avoids CPU memory copies during bulk stripe transfers (`Put`/`Get`) on InfiniBand or RoCE clusters. Using **Soft-RoCE (`rdma_rxe`)**, developers can also test RDMA code paths locally over standard Ethernet.

#### Q4: How does an external client interact with the cluster if it is not one of the 8 nodes?
An external machine (e.g., a login or post-processing node) links against `libpfs.so` and loads the same static bootstrap configuration (`M_0`, peer public keys `pk`, and its own secret key `sk_ext`), but is assigned **storage weight `0`** in the Cluster Map:
- Because its weight is `0`, CRUSH never maps any directory or stripe onto the external node.
- It executes the exact same 1-hop `open()`, `read()`, `write()`, `stat()`, and `truncate()` RPCs against `Nodes 0–7`, and receives Cluster Map updates ($M_e \rightarrow M_{e+1}$) lazily via piggybacked RPC replies.

---

### 6.2 Striping, CRUSH Placement & Metadata Layout

#### Q5: Why does CRUSH beat simple `hash(object_id) mod N` placement?
If you use `hash(oid) mod 8` and `Node 5` crashes (`N` changes from `8` to `7`), `hash(oid) mod 7` changes the destination of roughly 87.5% of objects across the cluster, forcing massive remapping.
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
1. **`Write ACK` (Fast Visibility & Metadata Release)**: Sent immediately after the Target OSD verifies the signed token/delegation, updates its RAM cache, and appends `(client_write_id, client_id, mtime, size)` to its journal. The application unblocks immediately, concurrent readers querying that OSD see the updated bytes in cache, and the client can already free its local metadata delta.
2. **`COMMIT(client_write_id)` (Safe Data Buffer Eviction)**: Sent once the OSD finishes flushing the data payload to persistent disk. Until this arrives, the client keeps the raw data in its local write-back RAM cache so it can re-send the data if the OSD crashes and reboots before flushing. Once `COMMIT(client_write_id)` arrives, the data is durable on disk and the client deletes its local buffer.

#### Q8: Why does the client need a "delegation signature" on writes?
When a client opens a file, the Metanode issues a **signed per-stripe token** authorizing *that client* to write to the file. However, during a write, the **Target Data OSD**—not the client—forwards `(size, mtime)` to the Metanode:
- Without delegation, a compromised or buggy OSD could arbitrarily alter a file's `size` or `mtime` at the Metanode.
- By attaching a lightweight client-signed capability (`delegation_sig = Sign_sk_cli(client_write_id, inode_id, osd_id, signed_token)`), the Target OSD proves to the Metanode that the client explicitly authorized it to commit that metadata update.

#### Q9: Why does the Metanode not need `client_write_id` when committing metadata?
`client_write_id` is a per-client recovery counter used solely between a client and a Data OSD to track which buffered writes can be evicted or must be replayed after a crash. At the Metanode, file `size` and `mtime` are monotonically non-decreasing under standard appends/updates—so the Metanode simply applies `max(current_size, new_size)` and `max(current_mtime, new_mtime)`.

#### Q10: Why can the OSD delete its journal entry as soon as the Metanode replies `Metadata COMMIT`?
The OSD's write-ahead journal bridges the crash window between flushing the data stripe to the OSD's local disk and updating the file's `size` and `mtime` at the Metanode. Once the Metanode confirms `Metadata COMMIT`, both the data (on the OSD's disk) and the metadata (on the Metanode) are durably persisted, so the journal record is immediately garbage-collected.

---

### 6.4 Concurrency Control, `stat()`, `truncate()`, and Namespace Ops

#### Q11: What are the four SeqDLM token modes (`PR`, `NBW`, `BW`, `PW`) and their exact compatibility rules?
From **SeqDLM (Section III-C, Table II)**, SeqDLM refines traditional locks into four modes ordered from least to most restrictive (`PR` / `NBW` $\rightarrow$ `BW` $\rightarrow$ `PW`):

| Token Mode | Full Name | Allowed Access & Purpose | Compatible With (Granted Lock State) |
| :--- | :--- | :--- | :--- |
| **`PR`** | Protective Read | Read-only access for concurrent readers (standard shared read lock). | **`PR`** only (`N` with `NBW`, `BW`, `PW`). |
| **`NBW`** | Non-Blocking Write | Write-only access (cannot read); relaxes blocking to allow early grant/revocation under high contention. | **`NBW` in `CANCELING` state only** (`N/Y` with `NBW`; `N` with `PR`, `BW`, `PW`). |
| **`BW`** | Blocking Write | Write-only access (cannot read) that preserves blocking across multiple resources (e.g., multi-stripe writes / `truncate()`). | **`NBW` in `CANCELING` state only** (`N/Y` with `NBW`; `N` with `PR`, `BW`, `PW`). |
| **`PW`** | Protective Write | Read + write access (most restrictive); used for atomic read-update operations (e.g., appends, partial-page writes). | **None** (`N` with all modes in both `GRANTED` and `CANCELING` states). |

**Full Lock Compatibility Matrix (LCM):**
*(Rows = incoming lock request; Columns = existing granted lock. `Y` = compatible; `N` = incompatible; `N/Y` = incompatible while granted lock is `GRANTED`, compatible once it enters `CANCELING`)*

| Request \ Granted | `PR` | `NBW` | `BW` | `PW` |
| :--- | :---: | :---: | :---: | :---: |
| **`PR`** | `Y` | `N` | `N` | `N` |
| **`NBW`** | `N` | `N/Y` | `N` | `N` |
| **`BW`** | `N` | `N/Y` | `N` | `N` |
| **`PW`** | `N` | `N` | `N` | `N` |

#### Q12: Why does `stat()` use an approximate timestamp cutoff $S_t$, and why does it fail if one OSD times out?
In HPC workloads where hundreds of processes write to shared files simultaneously, revoking every writer's token just to run `stat()` or `ls -l` would stall the job:
- The caller attaches its local timestamp $S_t$ as an **approximate global cutoff**, and the Metanode queries active writers and target OSDs for cached/journaled updates $< S_t$ while leaving `NBW` tokens intact.
- However, if any queried writer or OSD fails to respond, the Metanode cannot know whether that node holds a larger `size` or `mtime` prior to $S_t$—so `stat()` returns an explicit failure (`-EIO` / `-ETIMEDOUT`) rather than silently returning stale metadata.

#### Q13: Why doesn't `truncate()` force other writers to flush their RAM caches during `CANCELING`, and why must it wait for all OSDs?
1. **No flush on `CANCELING`**: Unflushed bytes sitting solely in a client's RAM have not been acknowledged by an OSD yet, and revoking the token immediately blocks any late flush attempts to that byte range.
2. **Per-OSD sequence numbers ($\mu_i$) & holes**: Tracking $\mu_i$ lets each OSD distinguish whether a higher-SN write already landed on a truncated page (in which case only the remaining tail of that page is zeroed) versus an untouched range (which becomes a zero-filled hole or trailing `EOF` page).
3. **Why wait for all OSDs before returning `COMMIT`**: Logging `TRUNCATE` in the Metanode's journal allows crash recovery if the Metanode reboots mid-operation, *provided* the client has not yet been told `truncate()` finished. Waiting for every involved OSD to confirm durable execution guarantees the client only receives `truncate() COMMIT` once the effect is applied everywhere.

#### Q14: Why does `pfs_opendir()` fetch the entire directory at once while `unlink()` commits immediately?
- **`pfs_opendir()` + `pfs_readdir()`**: Fetching the full directory snapshot in a single RPC eliminates per-entry network round-trips during directory scans (`ls`, `find`). Once cached in client RAM, `pfs_readdir()` merely advances a local pointer and cannot fail over the network; `pfs_close()` simply frees that buffer.
- **`unlink()`**: Removing a directory entry is a destructive namespace mutation—committing it immediately on the Metanode prevents a crash from resurrecting a deleted filename or leaving orphaned references.

---

### 6.5 Load Balancing (`GRACE`) & Hotspots

#### Q15: Why does `GRACE` only divert *stripe-creating* writes, and why does it wait for `Metadata COMMIT` before ACKing the client?
- **Existing stripes** already reside on a specific OSD's local disk; diverting an overwrite for stripe #2 would create conflicting copies across two OSDs. **Stripe-creating writes** allocate brand-new stripes, so routing them to an alternative `PG_diverted` (where the overloaded OSD is absent) avoids hotspots without background migration.
- **Waiting for `Metadata COMMIT`**: Unlike a normal write where `CRUSH(inode, stripe, M_e)` already points readers to the right OSD, a diverted stripe lives at an override location (`PG_diverted`) that other clients can only discover via the Metanode. Holding the client `Write ACK / COMMIT` until `Metadata COMMIT` finishes guarantees that once the writer unblocks, any other reader calling `open()` immediately sees `{stripe -> PG_diverted}`.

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
| **Data OSD (`OSD_i`) crashes permanently** | PG peer monitor detects timeout; Paxos commits $M_{e+1}$. | Stripes stored on `OSD_i` are lost (single-copy); reads/writes to those stripes return **`-EIO`** (zero silent corruption), while surviving `PGs` continue unaffected. |
| **Data OSD crashes mid-write & reboots** | OSD inspects its write-ahead journal sequentially on startup. | Unjournaled writes $\rightarrow$ **FAILURE** (client retries). Journaled writes $\rightarrow$ OSD requests client write-back: client reply + flush $\rightarrow$ **SUCCESS**; client timeout with prior flush $\rightarrow$ **SUCCESS**; client timeout without flush $\rightarrow$ **BEST EFFORT** (metadata adjusted). |
| **Client crashes mid-write** | Held SeqDLM tokens expire after lease timeout. | Writes already in an OSD's journal are reconciled via `(client_id, client_write_id)`; unflushed writes sitting only in the dead client's RAM are lost. |
| **Crash/timeout during `stat()`** | Metanode RPC timeout querying writers or target OSDs. | `stat()` returns an explicit error (`-EIO` / `-ETIMEDOUT`) rather than violating the $< S_t$ visibility cutoff. |
| **Crash/timeout during `truncate()`** | Metanode reboot journal scan or OSD RPC timeout. | If unjournaled or an OSD times out before all commit $\rightarrow$ op fails, client resends `truncate()`. If journaled on Metanode before crash $\rightarrow$ Metanode replays `truncate(new_size, mtime, \mu_i)` on reboot. |
| **Crash/timeout during `mkdir`/`rmdir`/`unlink`/`opendir`** | Client RPC timeout or Metanode unreachable. | Operation fails (`-ETIMEDOUT` / `-EIO`) and the client retries; once `pfs_opendir()` succeeds, `pfs_readdir()` and `pfs_close()` execute locally in RAM without failing. |
| **Network partition (e.g., 5 vs. 3 nodes)** | Nodes on the majority side (`>= 2/3` Paxos quorum) maintain leader lease. | Majority partition commits $M_{e+1}$ excluding unreachable nodes and continues I/O; minority partition loses quorum and freezes Cluster Map updates. |

---

## 7. Interface defenitions

### 7.1. Shared Types (used by all components)

#### 7.1.1 Message envelope

Every request starts with `req_hdr`, and every response starts with `resp_hdr`.

| Type | Fields |
| :--- | :--- |
| `req_hdr` | `sender_id` (client_id or node_id), `req_id` (unique per sender → safe retries), `epoch` (sender's map epoch), `sent_at` (timestamp), `hmac` (authentication - optional in v1) |
| `resp_hdr` | `req_id`, `status`, `epoch` (receiver's epoch), `new_map_if_stale` (full `ClusterMap` if `hdr.epoch < epoch`, else empty) |
| `status` | `OK` · `ENOENT` · `EEXIST` · `EACCES` · `EIO` · `ETIMEDOUT` · `STALE_EPOCH` · `GRACE` · `BAD_TOKEN` · `TOKEN_EXPIRED` |

#### 7.1.2 Cluster map

| Type | Fields |
| :--- | :--- |
| `ClusterMap` | `epoch: u64`, `stripe_size: u64`, `pg_count: u32`, `nodes: Map<node_id, NodeEntry= id: node_id`, `host_port: string`, `status: UP \| DOWN`, `weight: u32 >`, `pg_to_node: Map<pg_id, node_id>`, `placement_rule: CrushRule` |

<!--
| `NodeEntry` | `id: node_id`, `host_port: string`, `status: UP \| DOWN`, `weight: u32` (0 = external client), `pgs: List<pg_id>` |
-->

#### 7.1.3 Placement functions/ responsibilities

The placement functions need only `ClusterMap`:
- `metanode_of(dir_id) = pg_to_node[CRUSH(dir_id), cluster_map)]`
- `osd_of(inode_id, stripe_id) = pg_to_node[CRUSH((inode_id, stripe_id), cluster_map)]`
<!--
- `stripe_id = offset / stripe_size`, `offset_in_stripe = offset % stripe_size`
-->

#### 7.1.4 File metadata, tokens, deltas

| Type | Fields | Notes |
| :--- | :--- | :--- |
| `FileAttr` | `inode_id`, `type: FILE \| DIR`, `mode`, `uid`, `gid`, `size`, `mtime`, `ctime` | This is the "stat" in the replies. |
| `Diverted` | `Map<stripe_id, pg_id>` | GRACE overrides; part of the file's directory entry. |
| `Token` | `token_id`, `issuer` (metanode node_id), `inode_id`, `dir_id`, `mode: READ \| WRITE`, `stripe_first`, `stripe_last`, `holder` (client_id), `seq` (ordering number, needed by truncate), `expires_at` (lease), `sig` (signed by Metanode) | The OSD checks the token locally without contacting the Metanode. **[TBD: one token per stripe or one per stripe range]** **[TBD: mapping to SeqDLM PR/NBW/BW/PW later]** |
| `MetaDelta` | `size`, `mtime` | The new size/mtime after a write. The Metanode keeps the `max()`. |
| `Delegation` | `client_id`, `client_write_id`, `inode_id`, `stripe_id`, `osd_id`, `delta: MetaDelta`, `token_id`, `sig` (signed by client) | Allows the OSD to commit `delta` to the Metanode on the client's behalf. |

---

### 7.2. Client (`libpfs`)

#### 7.2.1 Internal state

**`ClientState`**

| Field | Type | Content |
| :--- | :--- | :--- |
| `client_id` | `u64` | Unique per libpfs instance **[TBD: node_id + pid, or assigned via bootstrap]** |
| `callback_addr` | `host_port` | Where Metanode/OSDs can reach this client (revoke, query_delta, write_committed). |
| `keys` | `(sk_client, pk: Map<node_id, pubkey>, hmac_key)` | From the bootstrap config. **[TBD: where the HMAC key comes from]** |
| `cluster_map` | `ClusterMap` (incl. `epoch`) | Replaced whenever a reply carries `new_map_if_stale`. |
| `open_handles` | `Map<fd, FileHandle>` | |
| `dir_handles` | `Map<dir_handle, DirSnapshot>` | Only if opendir/readdir is in scope. |
| `token_cache` | `Map<inode_id, List<CachedToken>>` | |
| `next_client_write_id` | `u64` | Starts at 1 and only increases. |
| `write_back_buf` | `Map<client_write_id, WriteBufEntry>` | |
| `read_cache` | `Map<(inode_id, stripe_id), bytes>` | Only valid while a `READ` token is held. **[TBD: needed in v1?]** |
| `grace_cache` | `Map<pg_id, expires_at>` | PGs that are overloaded right now. |

**`FileHandle`**

| Field | Type | Content |
| :--- | :--- | :--- |
| `fd` | `int` | Local only; never sent over the wire. |
| `path` | `string` | |
| `parent_dir_id` | `dir_id` | **[TBD: how a path becomes a dir_id: hash(path) or a walk over the path components]** |
| `metanode_id` | `node_id` | `metanode_of(parent_dir_id)` at open time. |
| `inode_id` | `u64` | |
| `flags` | `int` | `O_RDONLY / O_WRONLY / O_RDWR / O_CREAT / O_TRUNC / O_APPEND` |
| `pos` | `u64` | Current file offset. |
| `attr` | `FileAttr` | From the `open` reply; size/mtime are raised by the client's own writes. |
| `diverted` | `Diverted` | From the `open` reply. |
| `token_ids` | `List<token_id>` | Tokens obtained through this handle; released on `close`. |

**`CachedToken`** = `Token` + `state: VALID | CANCELING` (on `CANCELING` the client sends no new I/O with this token).

**`WriteBufEntry`**

| Field | Type | Content |
| :--- | :--- | :--- |
| `client_write_id` | `u64` | |
| `inode_id`, `stripe_id`, `offset_in_stripe`, `len` | | Where the bytes belong. |
| `data` | `bytes` | Kept until `COMMITTED`. |
| `delta` | `MetaDelta` | Kept until `ACKED`. |
| `target_osd`, `pg_id` | | `pg_id` is the diverted PG if GRACE was applied. |
| `token_id` | | |
| `state` | `BUFFERED → SENT → ACKED → COMMITTED` | `ACKED`: delta may be dropped. `COMMITTED`: data may be dropped and the entry is removed. |

**`DirSnapshot`** = `dir_id`, `entries: List<(name, FileAttr)>`, `cursor`.

#### 7.2.2 Operations: POSIX call → RPCs sent

| POSIX call | Local steps | RPC(s) sent | Returned to app |
| :--- | :--- | :--- | :--- |
| `open(path, flags, mode)` | find parent_dir_id; `metanode_of(parent_dir_id)` | `open` → Metanode (§3.2 #1) | new `fd`, or `-errno` |
| `close(fd)` | wait until every `WriteBufEntry` of this inode is at least `ACKED` **[TBD: or `COMMITTED`, which is sync-on-close]**; drop its tokens from the cache | `release` → Metanode (§3.2 #2) | `0` (local cleanup always succeeds; if release fails, the lease expires) |
| `truncate(path, len)` | drop own `write_back_buf` entries above `len` once the reply arrives | `truncate` → Metanode (§3.2 #3) | `0` / `-EIO` / `-ETIMEDOUT` |
| `write(fd, buf, n)` | split by stripe; per piece: `next_client_write_id++`, build `delta`, sign `Delegation`, store `WriteBufEntry(BUFFERED)` | if no `WRITE` token covers the stripe: `get_token` → Metanode (§3.2 #4a); then `write_stripe` → OSD (§4.2 #1) | `n` (after buffering, or after `WRITE_ACK`) **[TBD: return on buffer, or on ACK]** |
| `read(fd, buf, n)` | serve from `read_cache` if possible | if no `READ` token: `get_token` → Metanode; `read_stripe` → OSD (§4.2 #2) | bytes read |
| `stat(path)` | merge the reply with own un-ACKed `delta`s (own writes always visible) | `stat` → Metanode (§3.2 #5) | `struct stat` / `-EIO` / `-ETIMEDOUT` |
| `sync(fd)` | send everything `BUFFERED`, wait until all are `COMMITTED` | `write_stripe` | `0` / `-EIO` |

#### 7.2.3 Operations the client serves (callbacks)

| # | Operation | Caller → Callee | Request | Response | Notes |
| :-- | :--- | :--- | :--- | :--- | :--- |
| C1 | `revoke_token` | Metanode → Client | `hdr, token_id, inode_id, action: CANCEL \| DOWNGRADE` | `rhdr, token_id, ACK` | Used by truncate. The client does **not** flush; it marks the token `CANCELING` and drops it. |
| C2 | `query_delta` | Metanode → Client | `hdr, inode_id, S_t` | `rhdr, inode_id, size, mtime` | Max over own entries with `state < ACKED` and `mtime < S_t`. Used by stat. |
| C3 | `write_committed` | OSD → Client | `hdr, osd_id, client_write_ids: List<u64>` | none (one-way) | Entries become `COMMITTED` and are freed. |
| C4 | `write_back` | OSD → Client | `hdr, osd_id, client_write_ids: List<u64>` | `rhdr, found: List<(client_write_id, offset_in_stripe, data)>, missing: List<client_write_id>` | Only used when the OSD restarts after a crash. |

---

### 7.3. Metanode

#### 7.3.1 Internal state

**`MetanodeState`**

| Field | Type | Persistent? | Content |
| :--- | :--- | :--- | :--- |
| `node_id` | | yes | |
| `sk_meta` | key | yes | Signs tokens. |
| `cluster_map` | `ClusterMap` | (cached) | |
| `dirs` | `Map<dir_id, DirObject>` | **yes** | The directories this node owns (`metanode_of(dir_id) == node_id`). |
| `open_files` | `Map<inode_id, OpenFile>` | no (RAM) | Rebuilt after a crash: old tokens expire and clients re-open. |
| `meta_journal` | `List<TruncateRec>` | **yes** | |
| `next_inode_seq` | `u64` | yes | `inode_id = (node_id << 48) \| next_inode_seq` **[TBD]** |
| `next_token_id` | `u64` | no | |

**`DirObject`** = `dir_id`, `parent_dir_id`, `entries: Map<name, DirEntry>`

**`DirEntry`**

| Field | Content |
| :--- | :--- |
| `name` | |
| `attr: FileAttr` | Stored directly in the entry, with no separate inode lookup. For a sub-directory these are the sub-directory's **own** attributes. |
| `diverted: Diverted` | Files only. |
| `child_dir_id` | Sub-directories only. |

**`OpenFile`**

| Field | Content |
| :--- | :--- |
| `inode_id`, `dir_id` | |
| `tokens: Map<token_id, (Token, state: GRANTED \| CANCELING, holder_addr)>` | |
| `writers: Set<(client_id, callback_addr)>` | Clients holding a `WRITE` token; stat asks them. |
| `involved_osds: Set<node_id>` | Derived from the stripes covered by issued tokens; stat and truncate contact them. |
| `next_seq: u64` | Ordering number given to each new token. |

**`TruncateRec`** = `inode_id`, `dir_id`, `new_size`, `mtime`, `seq_per_osd: Map<node_id, seq>` (μᵢ), `pending_osds: Set<node_id>`, `requester: client_id`

#### 7.3.2 Operations (Metanode is the callee)

| # | Operation | Caller → Callee | Request | Response / ACK | Notes |
| :-- | :--- | :--- | :--- | :--- | :--- |
| 1 | `open` | Client → Metanode | `hdr, parent_dir_id, name, flags, mode, client_id, callback_addr` | `rhdr, inode_id, attr: FileAttr, diverted: Diverted, tokens: List<Token>, lease_expires` | Sketch: "reply token incl. stat". `O_CREAT` creates the `DirEntry` (size 0). Token mode follows `flags`. Errors: `ENOENT`, `EEXIST`, `EACCES`. |
| 2 | `release` (close) | Client → Metanode | `hdr, inode_id, token_ids: List<token_id>, client_id` | `rhdr, ACK` | Sketch: "close (incl. release)", reply "ack (cache release)". Removes the tokens and removes the client from `writers`. Idempotent. |
| 3 | `truncate` | Client → Metanode | `hdr, parent_dir_id, name, new_size, client_id` | `rhdr, COMMITTED, attr: FileAttr` (new size, mtime) | Sent only after **all** involved OSDs committed (sequence in §5.3). Error: `EIO` / `ETIMEDOUT`, and the client resends. **[TBD: `truncate.puml` also shows an early ACK after journaling]** |
| 4a | `get_token` (write/read) | Client → Metanode | `hdr, inode_id, mode: READ \| WRITE, stripe_first, stripe_last, client_id` | `rhdr, token: Token` | Sketch item 4, client side of write. Needed when no cached token covers the stripe. |
| 4b | `commit_meta` (write) | OSD → Metanode | `hdr, dir_id, inode_id, delta: MetaDelta, diverted_stripe: (stripe_id, pg_id)?, token, delegation` | `rhdr, META_COMMITTED, size, mtime` | Metadata side of write. Checks `token.sig` and `delegation.sig`, then `size = max(size, delta.size)`, `mtime = max(…)`, and writes the diversion into `DirEntry.diverted`. Idempotent. |
| 5 | `stat` | Client → Metanode | `hdr, parent_dir_id, name, S_t, ext: bool` | `rhdr, attr: FileAttr` | Sketch item 5. Fans out to C2 and §4.2 #3. If any participant fails to answer → `EIO` / `ETIMEDOUT`. `ext=true` on a directory → size = sum of child sizes **[TBD: direct children or the whole subtree]**. |

Not in the sketch yet, listed short **[TBD: in scope?]**:
`mkdir(hdr, parent_dir_id, name, mode) → {rhdr, dir_id}` ·
`rmdir(hdr, parent_dir_id, name) → {rhdr, ACK}` ·
`unlink(hdr, parent_dir_id, name) → {rhdr, ACK}` (then Metanode → OSD `dealloc(inode_id, stripe_ids)`) ·
`readdir(hdr, dir_id) → {rhdr, entries: List<(name, FileAttr)>}`

---

### 7.4. OSD

#### 7.4.1 Internal state

**`OsdState`**

| Field | Type | Persistent? | Content |
| :--- | :--- | :--- | :--- |
| `node_id` | | yes | |
| `cluster_map` | `ClusterMap` | (cached) | |
| `stripes` | `Map<(inode_id, stripe_id), StripeObj>` | **yes** | |
| `page_cache` | `Map<(inode_id, stripe_id, page_no), CachedPage>` | no | `CachedPage = (data, dirty: bool, seq)` |
| `write_journal` | `Map<(client_id, client_write_id), JournalEntry>` | **yes** | |
| `pg_load` | `Map<pg_id, (queue_depth, bytes_per_s)>` | no | Used to decide on GRACE. |
| `grace_threshold`, `grace_ttl` | config | | **[TBD: concrete values / metric]** |

**`StripeObj`**

| Field | Content |
| :--- | :--- |
| `inode_id`, `stripe_id`, `dir_id` | `dir_id` → where `commit_meta` goes, also after a reboot. |
| `length` | Logical end of file inside this stripe. |
| `page_seq: Map<page_no, seq>` | Highest token `seq` written per page. Truncate uses it to decide whether to zero or leave a hole. |
| `holes: Bitmap<page_no>` | Holes read as zeros. |
| `diverted_pg: pg_id?` | Set if the stripe is here because of GRACE. |
| `data` | On local disk. |

**`JournalEntry`**

| Field | Content |
| :--- | :--- |
| `client_id`, `client_write_id` | Key. |
| `inode_id`, `stripe_id`, `dir_id`, `offset_in_stripe`, `len` | Needed for `write_back` after a reboot. |
| `delta: MetaDelta` | |
| `seq` | From the token. |
| `diverted_pg: pg_id?` | |
| `token`, `delegation` | Re-sent with `commit_meta`. |
| `state: CACHED → FLUSHED` | Removed after `META_COMMITTED`. |

#### 7.4.2 Operations (OSD is the callee)

| # | Operation | Caller → Callee | Request | Response / ACK | Notes |
| :-- | :--- | :--- | :--- | :--- | :--- |
| 1 | `write_stripe` | Client → OSD | `hdr, inode_id, stripe_id, offset_in_stripe, len, data, client_write_id, delta: MetaDelta, token, delegation, diverted_pg?` | **a)** `rhdr, WRITE_ACK, client_write_id, written_bytes` · **b)** `rhdr, GRACE, overloaded_pg, ttl` · **c)** `rhdr, STALE_EPOCH, new_map` / `BAD_TOKEN` / `EIO` | a) is sent after the page cache is updated and the journal is appended. Later, C3 `write_committed` follows after the flush. b) only for writes that **create** a stripe. If `diverted_pg` is set, a) is sent only after `commit_meta` succeeds. |
| 2 | `read_stripe` | Client → OSD | `hdr, inode_id, stripe_id, offset_in_stripe, len, token` | `rhdr, data, bytes_read, eof: bool` | Holes → zeros. The stripe's node is `DOWN` → `EIO`. |
| 3 | `query_delta` | Metanode → OSD | `hdr, inode_id, S_t` | `rhdr, inode_id, size, mtime` | Max over `page_cache` and `write_journal` entries of this inode with `mtime < S_t`. |
| 4 | `truncate_stripes` | Metanode → OSD | `hdr, inode_id, stripe_ids: List, new_size, mtime, seq` (μᵢ) | `rhdr, COMMITTED, inode_id` | Per stripe: whole stripe ≥ new_size → hole/delete. Boundary stripe → set `length`; on the boundary page, zero the rest if `page_seq > seq`, else mark a hole. Answered only after the change is durable. Idempotent, because the Metanode may replay it. |

Calls the OSD makes itself: `commit_meta` (§3.2 #4b), `write_committed` (C3), `write_back` (C4).

---

### 7.5. Sequences per Operation (what goes in and out)

#### 7.5.1 `open`
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client → Metanode | `open(hdr, parent_dir_id, name, flags, mode, client_id, callback_addr)` |
| 2 | Metanode | Look up `DirEntry`, check `mode/uid`, create the entry if `O_CREAT`, issue `Token(s)` and add them to `OpenFile` |
| 3 | Metanode → Client | `{rhdr, inode_id, attr, diverted, tokens, lease_expires}` |
| 4 | Client | Create `FileHandle`, put tokens into `token_cache`, return `fd` |

#### 7.5.2 `write` (normal case)
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client | `WriteBufEntry(client_write_id=k, BUFFERED)`, sign `Delegation` |
| 2 | Client → OSD | `write_stripe(hdr, inode_id, stripe_id, off, len, data, k, delta, token, delegation)` |
| 3 | OSD | Check `token` and `delegation`, update `page_cache`, append `JournalEntry(CACHED)` |
| 4 | OSD → Client | `{rhdr, WRITE_ACK, k, written_bytes}` → client sets `ACKED` and drops `delta` |
| 5 | OSD | Flush to disk, `JournalEntry.state = FLUSHED` |
| 6 | OSD → Client | `write_committed(hdr, osd_id, [k])` → client frees `data` |
| 7 | OSD → Metanode | `commit_meta(hdr, dir_id, inode_id, delta, -, token, delegation)` |
| 8 | Metanode → OSD | `{rhdr, META_COMMITTED, size, mtime}` → OSD removes the `JournalEntry` |

#### 7.5.3 `write` with GRACE (only when it creates a new stripe)
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client → OSD_orig | `write_stripe(…)` |
| 2 | OSD_orig → Client | `{rhdr, GRACE, overloaded_pg, ttl}` → `grace_cache[overloaded_pg] = now + ttl` |
| 3 | Client → OSD_div | `write_stripe(…, diverted_pg = PG_div)` (PG_div is chosen so it does not land on the overloaded node) **[TBD: exact rule for choosing PG_div]** |
| 4 | OSD_div → Metanode | `commit_meta(…, diverted_stripe = (stripe_id, PG_div), …)` → `META_COMMITTED` |
| 5 | OSD_div → Client | `{rhdr, WRITE_ACK, k, written_bytes}` (only now), then `write_committed` after the flush |

#### 7.5.4 `truncate`
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client → Metanode | `truncate(hdr, parent_dir_id, name, new_size, client_id)` |
| 2 | Metanode → each conflicting holder | `revoke_token(hdr, token_id, inode_id, CANCEL)` → `{ACK}` (no flush) |
| 3 | Metanode | Append `TruncateRec(inode_id, new_size, mtime, seq_per_osd, pending_osds)` to `meta_journal` |
| 4 | Metanode → each involved OSD | `truncate_stripes(hdr, inode_id, stripe_ids, new_size, mtime, seq_i)` → `{COMMITTED}` |
| 5 | Metanode | All OSDs committed → `DirEntry.attr.size = new_size`, remove `TruncateRec` |
| 6 | Metanode → Client | `{rhdr, COMMITTED, attr}` |

#### 7.5.5 `stat`
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client → Metanode | `stat(hdr, parent_dir_id, name, S_t, ext)` |
| 2 | Metanode → each writer | `query_delta(hdr, inode_id, S_t)` → `{size_w, mtime_w}` |
| 3 | Metanode → each involved OSD | `query_delta(hdr, inode_id, S_t)` → `{size_o, mtime_o}` |
| 4 | Metanode | `attr.size = max(stored, size_w…, size_o…)`, same for `mtime`. No token is revoked. |
| 5 | Metanode → Client | `{rhdr, attr}`, or `EIO` / `ETIMEDOUT` if any participant did not answer |
| 6 | Client | Merge with own un-ACKed `delta`s |

#### 7.5.6 `close` / release
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client | Wait until every `WriteBufEntry` of this inode is `ACKED` (metadata is then safe on the OSD) |
| 2 | Client → Metanode | `release(hdr, inode_id, token_ids, client_id)` |
| 3 | Metanode → Client | `{rhdr, ACK}` → client drops the `FileHandle` and the tokens |

#### 7.5.7 `read`
| Step | From → To | Message |
| :-- | :--- | :--- |
| 1 | Client | `read_cache` hit with a valid `READ` token → done |
| 2 | Client → Metanode | (only without a token) `get_token(hdr, inode_id, READ, s_first, s_last, client_id)` → `{token}` |
| 3 | Client → OSD | `read_stripe(hdr, inode_id, stripe_id, off, len, token)` → `{data, bytes_read, eof}` |

---

## 8. End-to-End Worked Example (A File's Complete Lifecycle)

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
   - Client diverts Stripe 2 to `PG_19` (`Node 2`, where `Node 4` is not present), attaches `(client_write_id = 3, size = 10 MB, mtime = t_1)` + `delegation_sig`, and sends it to `Node 2`.
   - `Node 2` caches the data, logs `(3, client_1, t_1, 10 MB, PG_19)` in its journal, flushes to disk, commits `(size = 10 MB, mtime = t_1, stripe 2 -> PG_19)` to `Node 3` (Metanode), deletes its journal entry, and sends `Write ACK / COMMIT(3)` to the client (which frees its local RAM buffer).

3. **Querying File Size via `stat("/exp/run1/data.bin")`**:
   - Another client calls `stat()` with timestamp $S_t = t_2$.
   - `Node 3` checks its embedded metadata (`10 MB`) and queries active writers and target OSDs (`Nodes 1, 6, 2`) for any uncommitted updates $< t_2$. Provided all respond, it returns `size = 10 MB, mtime = t_1` without revoking tokens.

4. **Shrinking the File via `truncate("/exp/run1/data.bin", 6 MB)`**:
   - Client requests a **`BW` lock** on byte range `[6 MB, 10 MB]`.
   - `Node 3` revokes conflicting tokens covering `[6 MB, 10 MB]` (`CANCELING` $\rightarrow$ writers drop tokens and `ACK` without flushing), logs `TRUNCATE(6 MB, t_3, \mu_i)` in `Node 3`'s Metanode journal, instructs `Node 2` to deallocate **Stripe 2 (`8–10 MB`)** and `Node 6` to set `EOF` and zero-fill bytes `2–4 MB` of **Stripe 1 (`4–8 MB`)**, waits for `COMMIT` from both `Node 2` and `Node 6`, releases `BW`, and clears its journal entry.