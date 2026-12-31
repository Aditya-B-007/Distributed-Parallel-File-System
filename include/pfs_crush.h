#ifndef PFS_CRUSH_H
#define PFS_CRUSH_H

#include <cstdint>
#include <string>

#include "pfs_types.h"

namespace pfs {

// Computes a deterministic 64-bit hash for a string or object ID.
uint64_t crush_hash64(uint64_t a, uint64_t b);
uint64_t crush_hash_str(const std::string& s);

// Maps a directory ID to its Placement Group (PG).
uint32_t crush_dir_to_pg(uint64_t dir_id, const ClusterMap& map);

// Maps a file stripe (inode_id, stripe_id) to its Placement Group (PG).
uint32_t crush_stripe_to_pg(uint64_t inode_id, uint64_t stripe_id, const ClusterMap& map);

// Maps a Placement Group (PG) to an active, non-zero-weight OSD node_id.
// Uses deterministic weighted pseudo-random selection so node failures only
// affect PGs mapped to the failed node.
// Returns UINT32_MAX if no UP node with weight > 0 exists.
uint32_t crush_pg_to_osd(uint32_t pg_id, const ClusterMap& map);

// Convenience 1-hop lookups:
uint32_t crush_dir_to_osd(uint64_t dir_id, const ClusterMap& map);
uint32_t crush_stripe_to_osd(uint64_t inode_id, uint64_t stripe_id, const ClusterMap& map);

// Selects an alternative PG for GRACE load-balancing diversion avoiding exclude_osd_id.
uint32_t crush_select_diverted_pg(uint32_t orig_pg, uint32_t exclude_osd_id, const ClusterMap& map);

}  // namespace pfs

#endif  // PFS_CRUSH_H
