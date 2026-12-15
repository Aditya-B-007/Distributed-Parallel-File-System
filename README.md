# Distributed-Parallel-File-System

A user-space parallel file system built to run on an HPC cluster via Slurm using node-local SSDs.

## How the Distributed File System Works

Our architecture is a **symmetric, shared-nothing 8-node cluster** (Nodes 0–7) with no dedicated central metadata or monitor servers. Every node runs an **OSD Storage Engine** over local NVMe/SSD, and clients interact with it through `libpfs.so` (`pfs.h`).

### 1. Cluster & Node Layout
- **Bootstrap Config**: All participants start with a static initial cluster map ($M_0$), a participant secret key ($sk$), and peer public keys ($pk$) for HMAC request signing.
- **Client Library (`pfs.h`)**: Handles local CRUSH placement lookups, cached SeqDLM byte-range tokens (`PR`, `NBW`, `BW`, `PW`), a local write-back cache with monotonic sequence numbers (`SN`), and a `GRACE` lease cache.
- **OSD Storage Engine (Nodes 0–7)**: Each node runs a Stripe & Dir/Inode Store, **SeqDLM Lock Manager**, **SN-ordered Write-Ahead Journal**, and **GRACE Queue Monitor**.
- **Multi-Paxos Quorum (Nodes 0–2)**: Node 0 acts as the Paxos Leader (with a leader lease) and Nodes 1–2 as Acceptors (2/3 majority) to commit cluster map epochs ($M_e \rightarrow M_{e+1}$); Nodes 3–7 act as Learners.

### 2. 1-Hop Deterministic CRUSH Placement
Clients locate both metadata and data in a single hop without a central metadata server:
1. **Directory Lookup (`open()`)**: `CRUSH(parent_dir_id, M_e)` maps to the **Metanode** (Directory Primary OSD), which stores the directory object and **embedded file inodes** (mode, mtime, size, policy mode, and any diverted-stripe overrides).
2. **Data I/O (`read()` / `write()`)**: `CRUSH(inode_id, stripe_id, M_e)` maps directly to the single-copy **Target Data OSD** (unless overridden by a diverted-stripe entry in the inode).

### 3. Write Path & Journal Commit
1. **Open**: `open(path, O_WRONLY)` returns the file inode and an upfront **Shared Write Token**—no separate lock round-trip is needed.
2. **Buffered Write**: The client buffers the write in its local cache, assigns a monotonic `SN` and timestamp, and sends `write(inode_id, stripe_id, data, SN)` with an HMAC to the Target Data OSD.
3. **Journal & Async ACK**: The OSD verifies the HMAC and SeqDLM token, appends data + metadata delta to its `SN`-ordered Write-Ahead Journal, and returns a **Remote-Memory ACK** to unblock the client.
4. **Flush & Metadata Commit**: The OSD flushes the stripe to local NVMe/SSD, commits the metadata delta (`size`, `mtime`, `SN`) to the Metanode, and sends a durable `COMMIT` notification so the client can evict the `SN` entry from its local cache.

### 4. Consistency: `stat()` and `truncate()`
- **Timestamp-Bounded `stat(path, S_t)`**: The Metanode keeps active write tokens intact and queries active writers and target OSD journals for updates with timestamp $< S_t$, returning the maximum `(size, mtime)` without revoking tokens.
- **Sequence-Serialized `truncate(path, new_size)`**: The caller requests an exclusive **Blocking Write (`BW`)** lock. The Metanode revokes active tokens (`CANCELING`) so pending `SN`s flush, grants `BW` + `SN_trunc`, and the OSD logs `truncate(SN_trunc)` to its journal (extending with a zero-filled hole or shrinking/deallocating trailing stripes) before committing to the Metanode and releasing the lock.

### 5. Load Balancing via `GRACE` Period
To avoid hotspots without background data migration:
1. If a Primary OSD's local I/O queue exceeds a threshold on a new stripe creation, it replies with `STATUS_GRACE(ttl = T_grace)` (while still serving existing stripes).
2. The client caches the `GRACE` lease, diverts the new stripe write to the next OSD in the CRUSH list (`OSD2`), and `OSD2` piggybacks `{stripe_id -> OSD2}` onto the metadata update sent to the Metanode.
3. Future readers fetch the inode on `open()`, see the override, and read directly from `OSD2` in 1 hop.

### 6. Paxos Map Updates & Single-Copy Failure Recovery
- **Cluster Map Sync**: Heartbeat timeouts trigger Paxos to commit $M_{e+1}$. Clients learn about $M_{e+1}$ lazily via piggybacked replies on normal read/write RPCs.
- **OSD Crash**: Paxos marks `OSD_i` as `DOWN` in $M_{e+1}$. In **Durable Mode** (N-1 checkpoints), the system rolls back to the last atomic published checkpoint (lost unreplicated stripes return `-EIO`). In **Cache Mode** (N-N KV blocks), lost blocks return `-EIO` so the application recomputes them with zero silent corruption.
- **Client Crash Mid-Write**: Held SeqDLM tokens expire and are revoked; committed `SN`s in the OSD journal are replayed and preserved, while uncommitted writes in the client's local cache are lost (leaving a best-effort state / file hole).
