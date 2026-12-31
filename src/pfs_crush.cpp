#include "pfs_crush.h"

#include <cmath>
#include <limits>

namespace pfs {

namespace {

uint64_t splitmix64(uint64_t x) {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

}  // namespace

uint64_t crush_hash64(uint64_t a, uint64_t b) {
    return splitmix64(a ^ splitmix64(b + 0x517cc1b727220a95ULL));
}

uint64_t crush_hash_str(const std::string& s) {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return splitmix64(h);
}

uint32_t crush_dir_to_pg(uint64_t dir_id, const ClusterMap& map) {
    uint32_t num_pgs = map.num_pgs == 0 ? DEFAULT_NUM_PGS : map.num_pgs;
    return static_cast<uint32_t>(crush_hash64(dir_id, 0xD1200001ULL) % num_pgs);
}

uint32_t crush_stripe_to_pg(uint64_t inode_id, uint64_t stripe_id, const ClusterMap& map) {
    uint32_t num_pgs = map.num_pgs == 0 ? DEFAULT_NUM_PGS : map.num_pgs;
    return static_cast<uint32_t>(crush_hash64(inode_id, stripe_id) % num_pgs);
}

// Rendezvous (Highest Random Weight) hashing over active nodes:
// Minimizes remapping when a single node goes DOWN (only PGs on that node move).
uint32_t crush_pg_to_osd(uint32_t pg_id, const ClusterMap& map) {
    uint32_t best_node = std::numeric_limits<uint32_t>::max();
    double best_score = -1.0;

    for (const auto& node : map.nodes) {
        if (node.status != NodeStatus::UP || node.weight == 0) continue;
        uint64_t h = crush_hash64(pg_id, node.node_id);
        double u = (static_cast<double>(h >> 11) + 1.0) / static_cast<double>((1ULL << 53) + 1ULL);
        double score = -static_cast<double>(node.weight) / std::log(u);
        if (score > best_score) {
            best_score = score;
            best_node = node.node_id;
        }
    }
    return best_node;
}

uint32_t crush_dir_to_osd(uint64_t dir_id, const ClusterMap& map) {
    return crush_pg_to_osd(crush_dir_to_pg(dir_id, map), map);
}

uint32_t crush_stripe_to_osd(uint64_t inode_id, uint64_t stripe_id, const ClusterMap& map) {
    return crush_pg_to_osd(crush_stripe_to_pg(inode_id, stripe_id, map), map);
}

uint32_t crush_select_diverted_pg(uint32_t orig_pg, uint32_t exclude_osd_id, const ClusterMap& map) {
    uint32_t num_pgs = map.num_pgs == 0 ? DEFAULT_NUM_PGS : map.num_pgs;
    for (uint32_t offset = 1; offset < num_pgs; ++offset) {
        uint32_t candidate_pg = (orig_pg + offset) % num_pgs;
        uint32_t osd = crush_pg_to_osd(candidate_pg, map);
        if (osd != std::numeric_limits<uint32_t>::max() && osd != exclude_osd_id) {
            return candidate_pg;
        }
    }
    return orig_pg;
}

}  // namespace pfs
