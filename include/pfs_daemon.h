#ifndef PFS_DAEMON_H
#define PFS_DAEMON_H

#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "pfs_rpc.h"
#include "pfs_types.h"

namespace pfs {

// Symmetric storage daemon acting as both:
//   - Metanode (storing directory objects with embedded file metadata & lock tokens)
//   - Data OSD (storing raw single-copy file stripes + write-ahead journal)
class StorageDaemon {
public:
    StorageDaemon(uint32_t node_id,
                  const std::string& host,
                  uint16_t port,
                  const std::string& data_dir,
                  const std::string& secret_key,
                  const ClusterMap& initial_map);
    ~StorageDaemon();

    bool start();
    void stop();

    uint16_t bound_port() const { return bound_port_; }
    uint32_t node_id() const { return node_id_; }
    void update_cluster_map(const ClusterMap& new_map);
    ClusterMap cluster_map() const;

    // GRACE overload control (for testing & queue-depth threshold triggers)
    void set_grace_mode(bool enabled, uint64_t ttl_ms = 5000);

    // Paxos Leader API (Node 0): proposes marking failed_node_id DOWN in M_{e+1}.
    bool propose_node_down(uint32_t failed_node_id);

    // Recovery API: exposes count of WAL entries recovered on last start().
    size_t recovered_wal_entries() const { return recovered_wal_entries_; }

private:
    void accept_loop();
    void handle_connection(int client_fd);
    RpcMessage dispatch(const RpcMessage& req);

    // Metanode RPC handlers
    RpcMessage handle_open(const RpcMessage& req);
    RpcMessage handle_stat(const RpcMessage& req);
    RpcMessage handle_mkdir(const RpcMessage& req);
    RpcMessage handle_rmdir(const RpcMessage& req);
    RpcMessage handle_unlink(const RpcMessage& req);
    RpcMessage handle_opendir(const RpcMessage& req);
    RpcMessage handle_meta_commit(const RpcMessage& req);
    RpcMessage handle_request_pr_token(const RpcMessage& req);
    RpcMessage handle_truncate(const RpcMessage& req);

    // Data OSD RPC handlers
    RpcMessage handle_read_stripe(const RpcMessage& req);
    RpcMessage handle_write_stripe(const RpcMessage& req);
    RpcMessage handle_truncate_stripe(const RpcMessage& req);
    RpcMessage handle_delete_stripe(const RpcMessage& req);
    RpcMessage handle_query_meta_deltas(const RpcMessage& req);

    // Multi-Paxos handlers
    RpcMessage handle_paxos_prepare(const RpcMessage& req);
    RpcMessage handle_paxos_accept(const RpcMessage& req);
    RpcMessage handle_paxos_commit(const RpcMessage& req);
    RpcMessage handle_pg_failure_report(const RpcMessage& req);

    // Recovery helpers
    void recover_wal();
    void recover_truncate_wal();
    std::string truncate_journal_path() const;

    // Helpers
    std::string stripe_path(uint64_t inode_id, uint64_t stripe_id) const;
    std::string journal_path() const;
    void append_journal(const JournalEntry& entry);
    void remove_journal_entry(uint32_t client_id, uint64_t client_write_id);
    uint64_t next_inode_id();
    uint64_t now_ms() const;

    // Forwards committed metadata delta (size, mtime) to the parent dir's Metanode.
    bool send_meta_commit(uint64_t parent_dir_id, uint64_t inode_id,
                          uint64_t size, uint64_t mtime_ms,
                          const SignedToken& token,
                          uint32_t client_id, uint64_t client_write_id,
                          const std::string& delegation_sig);

    uint32_t node_id_;
    std::string host_;
    uint16_t port_;
    uint16_t bound_port_ = 0;
    std::string data_dir_;
    std::string secret_key_;

    int listen_fd_ = -1;
    std::atomic<bool> running_{false};
    std::thread accept_thread_;

    std::mutex map_mu_;
    ClusterMap cluster_map_;

    // In-memory directory store: dir_id -> (entry_name -> FileMetadata)
    std::mutex meta_mu_;
    std::map<uint64_t, std::map<std::string, FileMetadata>> dirs_;
    // Reverse index for fast meta_commit lookup: inode_id -> (parent_dir_id, name)
    std::map<uint64_t, std::pair<uint64_t, std::string>> inode_index_;
    std::atomic<uint64_t> inode_seq_{100};
    std::atomic<uint64_t> token_seq_{1};

    // In-memory stripe RAM cache + write-ahead journal
    std::mutex osd_mu_;
    std::map<std::pair<uint64_t, uint64_t>, std::vector<uint8_t>> stripe_cache_;
    std::vector<JournalEntry> journal_;

    // GRACE overload state
    std::atomic<bool> grace_mode_{false};
    std::atomic<uint64_t> grace_ttl_ms_{5000};

    // Multi-Paxos state (Acceptors: Nodes 1..2, Leader: Node 0)
    std::mutex paxos_mu_;
    uint64_t promised_ballot_ = 0;
    uint64_t accepted_ballot_ = 0;
    bool has_accepted_map_ = false;
    ClusterMap accepted_map_;

    // Truncate sequence number & recovery stats
    std::atomic<uint64_t> trunc_seq_{1};
    size_t recovered_wal_entries_ = 0;
};

}  // namespace pfs

#endif  // PFS_DAEMON_H
