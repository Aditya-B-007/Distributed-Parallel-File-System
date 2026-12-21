#ifndef PFS_TYPES_H
#define PFS_TYPES_H

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace pfs {

constexpr uint64_t DEFAULT_STRIPE_SIZE = 4 * 1024 * 1024;  // 4 MB
constexpr uint64_t ROOT_DIR_ID = 1;
constexpr uint32_t DEFAULT_NUM_PGS = 32;

enum class NodeStatus : uint8_t {
    UP = 1,
    DOWN = 0
};

struct NodeInfo {
    uint32_t node_id = 0;
    std::string host = "127.0.0.1";
    uint16_t port = 0;
    uint32_t weight = 100;  // 0 for external clients
    NodeStatus status = NodeStatus::UP;
};

struct ClusterMap {
    uint64_t epoch = 1;
    uint32_t num_pgs = DEFAULT_NUM_PGS;
    uint64_t stripe_size = DEFAULT_STRIPE_SIZE;
    std::vector<NodeInfo> nodes;

    const NodeInfo* find_node(uint32_t node_id) const {
        for (const auto& n : nodes) {
            if (n.node_id == node_id) return &n;
        }
        return nullptr;
    }
};

enum class TokenType : uint8_t {
    PR = 1,   // Protective Read
    NBW = 2,  // Non-Buffered Write
    BW = 3,   // Buffered Write
    PW = 4    // Parallel Write (per-stripe shared write)
};

struct SignedToken {
    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    uint32_t client_id = 0;
    uint32_t issuer_node_id = 0;
    TokenType type = TokenType::PW;
    uint64_t epoch = 1;
    uint64_t seq_num = 0;
    uint64_t expire_ms = 0;
    std::string signature_hex;
};

struct FileMetadata {
    uint64_t inode_id = 0;
    uint64_t parent_dir_id = 0;
    std::string name;
    bool is_dir = false;
    uint32_t mode = 0644;
    uint64_t size = 0;
    uint64_t mtime_ms = 0;
    // GRACE diverted PG map: stripe_id -> diverted_pg_id
    std::map<uint64_t, uint32_t> diverted_pgs;
};

struct JournalEntry {
    uint32_t client_id = 0;
    uint64_t client_write_id = 0;
    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    uint64_t size = 0;
    uint64_t mtime_ms = 0;
    bool flushed_to_disk = false;
    bool meta_committed = false;
};

// Error codes returned in RPC status
constexpr int32_t STATUS_OK = 0;
constexpr int32_t STATUS_ENOENT = -2;
constexpr int32_t STATUS_EIO = -5;
constexpr int32_t STATUS_EEXIST = -17;
constexpr int32_t STATUS_ENOTDIR = -20;
constexpr int32_t STATUS_EISDIR = -21;
constexpr int32_t STATUS_ENOTEMPTY = -39;
constexpr int32_t STATUS_EACCES = -13;
constexpr int32_t STATUS_ETIMEDOUT = -110;
constexpr int32_t STATUS_STALE_EPOCH = -200;
constexpr int32_t STATUS_GRACE = -201;

// RPC message types
enum class RpcType : uint16_t {
    PING = 1,
    OPEN = 10,
    READ_STRIPE = 11,
    WRITE_STRIPE = 12,
    META_COMMIT = 13,
    REQUEST_PR_TOKEN = 14,
    STAT = 20,
    TRUNCATE = 21,
    TRUNCATE_STRIPE = 22,
    MKDIR = 30,
    RMDIR = 31,
    UNLINK = 32,
    OPENDIR = 33,
    DELETE_STRIPE = 34,
    GET_CLUSTER_MAP = 40,
    // Multi-Paxos & PG failure reporting
    PAXOS_PREPARE = 50,
    PAXOS_ACCEPT = 51,
    PAXOS_COMMIT = 52,
    PG_FAILURE_REPORT = 53,
    // Timestamp-bounded stat delta query
    QUERY_META_DELTAS = 60
};

}  // namespace pfs

#endif  // PFS_TYPES_H
