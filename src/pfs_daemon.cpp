#include "pfs_daemon.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>

#include "pfs_crush.h"
#include "pfs_crypto.h"
#include "pfs_rpc.h"

namespace pfs {

StorageDaemon::StorageDaemon(uint32_t node_id,
                             const std::string& host,
                             uint16_t port,
                             const std::string& data_dir,
                             const std::string& secret_key,
                             const ClusterMap& initial_map)
    : node_id_(node_id),
      host_(host),
      port_(port),
      data_dir_(data_dir),
      secret_key_(secret_key),
      cluster_map_(initial_map) {
    // Ensure root directory object exists in memory for the Metanode owning ROOT_DIR_ID.
    dirs_[ROOT_DIR_ID] = {};
}

StorageDaemon::~StorageDaemon() {
    stop();
}

bool StorageDaemon::start() {
    if (running_.load()) return true;
    ::mkdir(data_dir_.c_str(), 0755);

    uint16_t actual_port = 0;
    listen_fd_ = create_listen_socket(host_, port_, &actual_port);
    if (listen_fd_ < 0) return false;
    bound_port_ = actual_port;

    running_.store(true);
    // Replay uncommitted WAL and Metanode truncate journal entries on startup/reboot
    recover_wal();
    recover_truncate_wal();
    accept_thread_ = std::thread(&StorageDaemon::accept_loop, this);
    return true;
}

void StorageDaemon::stop() {
    if (!running_.exchange(false)) return;
    if (listen_fd_ >= 0) {
        ::shutdown(listen_fd_, SHUT_RDWR);
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
    if (accept_thread_.joinable()) {
        accept_thread_.join();
    }
}

void StorageDaemon::update_cluster_map(const ClusterMap& new_map) {
    std::lock_guard<std::mutex> lk(map_mu_);
    if (new_map.epoch >= cluster_map_.epoch) {
        cluster_map_ = new_map;
    }
}

ClusterMap StorageDaemon::cluster_map() const {
    std::lock_guard<std::mutex> lk(const_cast<std::mutex&>(map_mu_));
    return cluster_map_;
}

void StorageDaemon::set_grace_mode(bool enabled, uint64_t ttl_ms) {
    grace_ttl_ms_.store(ttl_ms);
    grace_mode_.store(enabled);
}

void StorageDaemon::accept_loop() {
    while (running_.load()) {
        struct sockaddr_in cli_addr{};
        socklen_t cli_len = sizeof(cli_addr);
        int cfd = ::accept(listen_fd_, reinterpret_cast<struct sockaddr*>(&cli_addr), &cli_len);
        if (cfd < 0) {
            if (!running_.load()) break;
            continue;
        }
        std::thread(&StorageDaemon::handle_connection, this, cfd).detach();
    }
}

void StorageDaemon::handle_connection(int client_fd) {
    RpcMessage req;
    if (recv_rpc(client_fd, req)) {
        RpcMessage resp = dispatch(req);
        send_rpc(client_fd, resp);
    }
    ::close(client_fd);
}

RpcMessage StorageDaemon::dispatch(const RpcMessage& req) {
    uint64_t current_epoch = 0;
    {
        std::lock_guard<std::mutex> lk(map_mu_);
        current_epoch = cluster_map_.epoch;
    }

    switch (req.type) {
        case RpcType::PING: {
            RpcMessage resp;
            resp.type = RpcType::PING;
            resp.status = STATUS_OK;
            resp.epoch = current_epoch;
            return resp;
        }
        case RpcType::OPEN: return handle_open(req);
        case RpcType::STAT: return handle_stat(req);
        case RpcType::MKDIR: return handle_mkdir(req);
        case RpcType::RMDIR: return handle_rmdir(req);
        case RpcType::UNLINK: return handle_unlink(req);
        case RpcType::OPENDIR: return handle_opendir(req);
        case RpcType::META_COMMIT: return handle_meta_commit(req);
        case RpcType::REQUEST_PR_TOKEN: return handle_request_pr_token(req);
        case RpcType::TRUNCATE: return handle_truncate(req);
        case RpcType::READ_STRIPE: return handle_read_stripe(req);
        case RpcType::WRITE_STRIPE: return handle_write_stripe(req);
        case RpcType::TRUNCATE_STRIPE: return handle_truncate_stripe(req);
        case RpcType::DELETE_STRIPE: return handle_delete_stripe(req);
        case RpcType::GET_CLUSTER_MAP: {
            RpcMessage resp;
            resp.type = RpcType::GET_CLUSTER_MAP;
            resp.status = STATUS_OK;
            ClusterMap m = cluster_map();
            resp.epoch = m.epoch;
            ByteWriter w;
            w.put_cluster_map(m);
            resp.payload = w.take();
            return resp;
        }
        case RpcType::PAXOS_PREPARE: return handle_paxos_prepare(req);
        case RpcType::PAXOS_ACCEPT: return handle_paxos_accept(req);
        case RpcType::PAXOS_COMMIT: return handle_paxos_commit(req);
        case RpcType::PG_FAILURE_REPORT: return handle_pg_failure_report(req);
        case RpcType::QUERY_META_DELTAS: return handle_query_meta_deltas(req);
        default: {
            RpcMessage resp;
            resp.type = req.type;
            resp.status = STATUS_EIO;
            resp.epoch = current_epoch;
            return resp;
        }
    }
}

uint64_t StorageDaemon::next_inode_id() {
    uint64_t seq = inode_seq_.fetch_add(1);
    return (static_cast<uint64_t>(node_id_) << 48) | seq;
}

uint64_t StorageDaemon::now_ms() const {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

std::string StorageDaemon::stripe_path(uint64_t inode_id, uint64_t stripe_id) const {
    std::ostringstream oss;
    oss << data_dir_ << "/stripe_" << inode_id << "_" << stripe_id << ".bin";
    return oss.str();
}

std::string StorageDaemon::journal_path() const {
    return data_dir_ + "/wal.log";
}

void StorageDaemon::append_journal(const JournalEntry& entry) {
    journal_.push_back(entry);
    std::ofstream ofs(journal_path(), std::ios::app);
    if (ofs) {
        ofs << "ADD " << entry.client_id << ' ' << entry.client_write_id << ' '
            << entry.inode_id << ' ' << entry.stripe_id << ' '
            << entry.size << ' ' << entry.mtime_ms << '\n';
    }
}

void StorageDaemon::remove_journal_entry(uint32_t client_id, uint64_t client_write_id) {
    journal_.erase(
        std::remove_if(journal_.begin(), journal_.end(),
                       [&](const JournalEntry& e) {
                           return e.client_id == client_id && e.client_write_id == client_write_id;
                       }),
        journal_.end());
    std::ofstream ofs(journal_path(), std::ios::app);
    if (ofs) {
        ofs << "COMMIT " << client_id << ' ' << client_write_id << '\n';
    }
}

// --- Metanode handlers ---

RpcMessage StorageDaemon::handle_open(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::OPEN;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    std::string name;
    int32_t flags = 0;
    uint32_t mode = 0644;
    uint32_t client_id = 0;
    if (!r.get_u64(parent_dir_id) || !r.get_str(name) || !r.get_i32(flags) ||
        !r.get_u32(mode) || !r.get_u32(client_id)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    uint64_t epoch = 1;
    {
        std::lock_guard<std::mutex> lk(map_mu_);
        epoch = cluster_map_.epoch;
    }
    resp.epoch = epoch;

    FileMetadata meta;
    {
        std::lock_guard<std::mutex> lk(meta_mu_);
        auto& dir_entries = dirs_[parent_dir_id];
        auto it = dir_entries.find(name);
        if (it == dir_entries.end()) {
            if ((flags & O_CREAT) == 0) {
                resp.status = STATUS_ENOENT;
                return resp;
            }
            meta.inode_id = next_inode_id();
            meta.parent_dir_id = parent_dir_id;
            meta.name = name;
            meta.is_dir = false;
            meta.mode = mode;
            meta.size = 0;
            meta.mtime_ms = now_ms();
            dir_entries[name] = meta;
            inode_index_[meta.inode_id] = {parent_dir_id, name};
        } else {
            if (it->second.is_dir) {
                resp.status = STATUS_EISDIR;
                return resp;
            }
            meta = it->second;
        }
    }

    // Grant a signed per-stripe shared write token (PW) for stripe 0 (and reusable for file).
    SignedToken tok;
    tok.inode_id = meta.inode_id;
    tok.stripe_id = 0;
    tok.client_id = client_id;
    tok.issuer_node_id = node_id_;
    tok.type = TokenType::PW;
    tok.epoch = epoch;
    tok.seq_num = token_seq_.fetch_add(1);
    tok.expire_ms = now_ms() + 60000;
    tok.signature_hex = sign_token(secret_key_, tok);

    ByteWriter w;
    w.put_meta(meta);
    w.put_token(tok);
    resp.status = STATUS_OK;
    resp.payload = w.take();
    return resp;
}

RpcMessage StorageDaemon::handle_stat(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::STAT;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    std::string name;
    if (!r.get_u64(parent_dir_id) || !r.get_str(name)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(meta_mu_);
    auto dit = dirs_.find(parent_dir_id);
    if (dit == dirs_.end()) {
        resp.status = STATUS_ENOENT;
        return resp;
    }
    auto eit = dit->second.find(name);
    if (eit == dit->second.end()) {
        resp.status = STATUS_ENOENT;
        return resp;
    }

    ByteWriter w;
    w.put_meta(eit->second);
    resp.status = STATUS_OK;
    resp.payload = w.take();
    return resp;
}

RpcMessage StorageDaemon::handle_mkdir(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::MKDIR;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    std::string name;
    uint32_t mode = 0755;
    if (!r.get_u64(parent_dir_id) || !r.get_str(name) || !r.get_u32(mode)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(meta_mu_);
    auto& entries = dirs_[parent_dir_id];
    if (entries.find(name) != entries.end()) {
        resp.status = STATUS_EEXIST;
        return resp;
    }
    FileMetadata meta;
    meta.inode_id = next_inode_id();
    meta.parent_dir_id = parent_dir_id;
    meta.name = name;
    meta.is_dir = true;
    meta.mode = mode;
    meta.size = 0;
    meta.mtime_ms = now_ms();
    entries[name] = meta;
    inode_index_[meta.inode_id] = {parent_dir_id, name};

    ByteWriter w;
    w.put_meta(meta);
    resp.status = STATUS_OK;
    resp.payload = w.take();
    return resp;
}

RpcMessage StorageDaemon::handle_rmdir(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::RMDIR;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    std::string name;
    if (!r.get_u64(parent_dir_id) || !r.get_str(name)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(meta_mu_);
    auto dit = dirs_.find(parent_dir_id);
    if (dit == dirs_.end()) {
        resp.status = STATUS_ENOENT;
        return resp;
    }
    auto eit = dit->second.find(name);
    if (eit == dit->second.end()) {
        resp.status = STATUS_ENOENT;
        return resp;
    }
    if (!eit->second.is_dir) {
        resp.status = STATUS_ENOTDIR;
        return resp;
    }
    uint64_t dir_id = eit->second.inode_id;
    inode_index_.erase(dir_id);
    dit->second.erase(eit);
    resp.status = STATUS_OK;
    return resp;
}

RpcMessage StorageDaemon::handle_unlink(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::UNLINK;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    std::string name;
    if (!r.get_u64(parent_dir_id) || !r.get_str(name)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    uint64_t inode_id = 0;
    uint64_t file_size = 0;
    {
        std::lock_guard<std::mutex> lk(meta_mu_);
        auto dit = dirs_.find(parent_dir_id);
        if (dit == dirs_.end()) {
            resp.status = STATUS_ENOENT;
            return resp;
        }
        auto eit = dit->second.find(name);
        if (eit == dit->second.end()) {
            resp.status = STATUS_ENOENT;
            return resp;
        }
        if (eit->second.is_dir) {
            resp.status = STATUS_EISDIR;
            return resp;
        }
        inode_id = eit->second.inode_id;
        file_size = eit->second.size;
        // Commit immediately on Metanode to prevent namespace/data inconsistency
        inode_index_.erase(inode_id);
        dit->second.erase(eit);
    }

    // Best-effort async-style stripe cleanup on Data OSDs
    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(map_mu_);
        map_copy = cluster_map_;
    }
    uint64_t num_stripes = (file_size + map_copy.stripe_size - 1) / map_copy.stripe_size;
    if (num_stripes == 0) num_stripes = 1;
    for (uint64_t sid = 0; sid < num_stripes; ++sid) {
        uint32_t osd_id = crush_stripe_to_osd(inode_id, sid, map_copy);
        const NodeInfo* node = map_copy.find_node(osd_id);
        if (!node) continue;
        ByteWriter w;
        w.put_u64(inode_id);
        w.put_u64(sid);
        RpcMessage del_req;
        del_req.type = RpcType::DELETE_STRIPE;
        del_req.epoch = map_copy.epoch;
        del_req.payload = w.take();
        RpcMessage del_resp;
        rpc_call(node->host, node->port, del_req, del_resp, 2000);
    }

    resp.status = STATUS_OK;
    return resp;
}

RpcMessage StorageDaemon::handle_opendir(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::OPENDIR;
    ByteReader r(req.payload);

    uint64_t dir_id = 0;
    if (!r.get_u64(dir_id)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(meta_mu_);
    auto dit = dirs_.find(dir_id);
    ByteWriter w;
    if (dit == dirs_.end()) {
        w.put_u32(0);
    } else {
        w.put_u32(static_cast<uint32_t>(dit->second.size()));
        for (const auto& kv : dit->second) {
            w.put_meta(kv.second);
        }
    }
    resp.status = STATUS_OK;
    resp.payload = w.take();
    return resp;
}

RpcMessage StorageDaemon::handle_request_pr_token(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::REQUEST_PR_TOKEN;
    ByteReader r(req.payload);

    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    uint32_t client_id = 0;
    if (!r.get_u64(inode_id) || !r.get_u64(stripe_id) || !r.get_u32(client_id)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    uint64_t epoch = 1;
    {
        std::lock_guard<std::mutex> lk(map_mu_);
        epoch = cluster_map_.epoch;
    }

    SignedToken tok;
    tok.inode_id = inode_id;
    tok.stripe_id = stripe_id;
    tok.client_id = client_id;
    tok.issuer_node_id = node_id_;
    tok.type = TokenType::PR;
    tok.epoch = epoch;
    tok.seq_num = token_seq_.fetch_add(1);
    tok.expire_ms = now_ms() + 60000;
    tok.signature_hex = sign_token(secret_key_, tok);

    ByteWriter w;
    w.put_token(tok);
    resp.status = STATUS_OK;
    resp.epoch = epoch;
    resp.payload = w.take();
    return resp;
}

RpcMessage StorageDaemon::handle_meta_commit(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::META_COMMIT;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    uint64_t inode_id = 0;
    uint64_t new_size = 0;
    uint64_t new_mtime = 0;
    SignedToken tok;
    if (!r.get_u64(parent_dir_id) || !r.get_u64(inode_id) ||
        !r.get_u64(new_size) || !r.get_u64(new_mtime) || !r.get_token(tok)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    if (!verify_token(secret_key_, tok)) {
        resp.status = STATUS_EACCES;
        return resp;
    }

    std::lock_guard<std::mutex> lk(meta_mu_);
    auto idx = inode_index_.find(inode_id);
    if (idx == inode_index_.end()) {
        resp.status = STATUS_ENOENT;
        return resp;
    }
    auto& meta = dirs_[idx->second.first][idx->second.second];
    // Retain max(size, mtime) — no sequence number required for write commits.
    if (new_size > meta.size) meta.size = new_size;
    if (new_mtime > meta.mtime_ms) meta.mtime_ms = new_mtime;

    resp.status = STATUS_OK;
    return resp;
}

RpcMessage StorageDaemon::handle_truncate(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::TRUNCATE;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    std::string name;
    uint64_t new_size = 0;
    if (!r.get_u64(parent_dir_id) || !r.get_str(name) || !r.get_u64(new_size)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    uint64_t inode_id = 0;
    uint64_t old_size = 0;
    {
        std::lock_guard<std::mutex> lk(meta_mu_);
        auto dit = dirs_.find(parent_dir_id);
        if (dit == dirs_.end()) {
            resp.status = STATUS_ENOENT;
            return resp;
        }
        auto eit = dit->second.find(name);
        if (eit == dit->second.end()) {
            resp.status = STATUS_ENOENT;
            return resp;
        }
        if (eit->second.is_dir) {
            resp.status = STATUS_EISDIR;
            return resp;
        }
        inode_id = eit->second.inode_id;
        old_size = eit->second.size;
    }

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(map_mu_);
        map_copy = cluster_map_;
    }

    // All-OSD commit barrier for shrink/extend
    if (new_size < old_size) {
        uint64_t last_stripe = new_size / map_copy.stripe_size;
        uint64_t old_last_stripe = old_size / map_copy.stripe_size;
        for (uint64_t sid = last_stripe; sid <= old_last_stripe; ++sid) {
            uint64_t stripe_limit = (sid == last_stripe) ? (new_size % map_copy.stripe_size) : 0;
            uint32_t osd_id = crush_stripe_to_osd(inode_id, sid, map_copy);
            const NodeInfo* node = map_copy.find_node(osd_id);
            if (!node) {
                resp.status = STATUS_EIO;
                return resp;
            }
            ByteWriter w;
            w.put_u64(inode_id);
            w.put_u64(sid);
            w.put_u64(stripe_limit);
            RpcMessage tr_req;
            tr_req.type = RpcType::TRUNCATE_STRIPE;
            tr_req.epoch = map_copy.epoch;
            tr_req.payload = w.take();
            RpcMessage tr_resp;
            if (!rpc_call(node->host, node->port, tr_req, tr_resp, 5000) ||
                tr_resp.status != STATUS_OK) {
                resp.status = STATUS_EIO;
                return resp;
            }
        }
    }

    {
        std::lock_guard<std::mutex> lk(meta_mu_);
        auto& meta = dirs_[parent_dir_id][name];
        meta.size = new_size;
        meta.mtime_ms = now_ms();
    }

    resp.status = STATUS_OK;
    return resp;
}

// --- Data OSD handlers ---

RpcMessage StorageDaemon::handle_read_stripe(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::READ_STRIPE;
    ByteReader r(req.payload);

    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    uint64_t offset = 0;
    uint64_t len = 0;
    SignedToken tok;
    if (!r.get_u64(inode_id) || !r.get_u64(stripe_id) ||
        !r.get_u64(offset) || !r.get_u64(len) || !r.get_token(tok)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    if (!verify_token(secret_key_, tok)) {
        resp.status = STATUS_EACCES;
        return resp;
    }

    std::lock_guard<std::mutex> lk(osd_mu_);
    auto key = std::make_pair(inode_id, stripe_id);
    std::vector<uint8_t> out;

    auto it = stripe_cache_.find(key);
    if (it != stripe_cache_.end()) {
        if (offset < it->second.size()) {
            size_t avail = std::min<size_t>(len, it->second.size() - offset);
            out.assign(it->second.begin() + offset, it->second.begin() + offset + avail);
        }
    } else {
        // Fallback to local persistent storage
        std::ifstream ifs(stripe_path(inode_id, stripe_id), std::ios::binary);
        if (ifs) {
            ifs.seekg(static_cast<std::streamoff>(offset), std::ios::beg);
            out.resize(len);
            ifs.read(reinterpret_cast<char*>(out.data()), static_cast<std::streamsize>(len));
            out.resize(static_cast<size_t>(ifs.gcount()));
        }
    }

    ByteWriter w;
    w.put_bytes(out);
    resp.status = STATUS_OK;
    resp.payload = w.take();
    return resp;
}

RpcMessage StorageDaemon::handle_write_stripe(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::WRITE_STRIPE;
    ByteReader r(req.payload);

    uint64_t parent_dir_id = 0;
    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    uint64_t stripe_offset = 0;
    uint64_t new_file_size = 0;
    uint64_t mtime_ms = 0;
    uint32_t client_id = 0;
    uint64_t client_write_id = 0;
    SignedToken tok;
    std::string delegation_sig;
    std::vector<uint8_t> data;

    if (!r.get_u64(parent_dir_id) || !r.get_u64(inode_id) || !r.get_u64(stripe_id) ||
        !r.get_u64(stripe_offset) || !r.get_u64(new_file_size) || !r.get_u64(mtime_ms) ||
        !r.get_u32(client_id) || !r.get_u64(client_write_id) ||
        !r.get_token(tok) || !r.get_str(delegation_sig) || !r.get_bytes(data)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    // Verify signed token issued by Metanode
    if (!verify_token(secret_key_, tok)) {
        resp.status = STATUS_EACCES;
        return resp;
    }

    // GRACE overload check: reject NEW stripe allocation while serving existing stripes.
    if (grace_mode_.load()) {
        std::lock_guard<std::mutex> lk(osd_mu_);
        auto key = std::make_pair(inode_id, stripe_id);
        bool exists = (stripe_cache_.find(key) != stripe_cache_.end());
        if (!exists) {
            struct stat st{};
            exists = (::stat(stripe_path(inode_id, stripe_id).c_str(), &st) == 0);
        }
        if (!exists) {
            ClusterMap m = cluster_map();
            uint32_t orig_pg = crush_stripe_to_pg(inode_id, stripe_id, m);
            ByteWriter w;
            w.put_u64(grace_ttl_ms_.load());
            w.put_u32(orig_pg);
            resp.status = STATUS_GRACE;
            resp.epoch = m.epoch;
            resp.payload = w.take();
            return resp;
        }
    }

    // Phase 1: Update OSD RAM cache + append write-ahead journal
    {
        std::lock_guard<std::mutex> lk(osd_mu_);
        auto key = std::make_pair(inode_id, stripe_id);
        auto& buf = stripe_cache_[key];
        size_t end_pos = static_cast<size_t>(stripe_offset) + data.size();
        if (end_pos > buf.size()) buf.resize(end_pos, 0);
        if (!data.empty()) {
            std::memcpy(buf.data() + stripe_offset, data.data(), data.size());
        }

        JournalEntry je;
        je.client_id = client_id;
        je.client_write_id = client_write_id;
        je.inode_id = inode_id;
        je.stripe_id = stripe_id;
        je.size = new_file_size;
        je.mtime_ms = mtime_ms;
        append_journal(je);

        // Phase 2: Flush data to local persistent storage
        std::ofstream ofs(stripe_path(inode_id, stripe_id),
                          std::ios::binary | std::ios::in | std::ios::out);
        if (!ofs) {
            ofs.open(stripe_path(inode_id, stripe_id), std::ios::binary | std::ios::out);
        }
        if (ofs) {
            ofs.seekp(static_cast<std::streamoff>(stripe_offset), std::ios::beg);
            if (!data.empty()) {
                ofs.write(reinterpret_cast<const char*>(data.data()),
                          static_cast<std::streamsize>(data.size()));
            }
            ofs.flush();
        }
    }

    // Phase 3: Forward (size, mtime) to parent dir's Metanode and clean up journal entry
    if (send_meta_commit(parent_dir_id, inode_id, new_file_size, mtime_ms,
                         tok, client_id, client_write_id, delegation_sig)) {
        std::lock_guard<std::mutex> lk(osd_mu_);
        remove_journal_entry(client_id, client_write_id);
    }

    ByteWriter w;
    w.put_u64(client_write_id);
    resp.status = STATUS_OK;
    resp.payload = w.take();
    return resp;
}

bool StorageDaemon::send_meta_commit(uint64_t parent_dir_id, uint64_t inode_id,
                                     uint64_t size, uint64_t mtime_ms,
                                     const SignedToken& token,
                                     uint32_t /*client_id*/, uint64_t /*client_write_id*/,
                                     const std::string& /*delegation_sig*/) {
    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(map_mu_);
        map_copy = cluster_map_;
    }

    uint32_t meta_osd = crush_dir_to_osd(parent_dir_id, map_copy);
    const NodeInfo* node = map_copy.find_node(meta_osd);
    if (!node) return false;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_u64(inode_id);
    w.put_u64(size);
    w.put_u64(mtime_ms);
    w.put_token(token);

    RpcMessage req;
    req.type = RpcType::META_COMMIT;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    return rpc_call(node->host, node->port, req, resp, 5000) && resp.status == STATUS_OK;
}

RpcMessage StorageDaemon::handle_truncate_stripe(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::TRUNCATE_STRIPE;
    ByteReader r(req.payload);

    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    uint64_t limit = 0;
    if (!r.get_u64(inode_id) || !r.get_u64(stripe_id) || !r.get_u64(limit)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(osd_mu_);
    auto key = std::make_pair(inode_id, stripe_id);
    if (limit == 0) {
        stripe_cache_.erase(key);
        ::unlink(stripe_path(inode_id, stripe_id).c_str());
    } else {
        auto it = stripe_cache_.find(key);
        if (it != stripe_cache_.end() && it->second.size() > limit) {
            it->second.resize(static_cast<size_t>(limit));
        }
        ::truncate(stripe_path(inode_id, stripe_id).c_str(), static_cast<off_t>(limit));
    }

    resp.status = STATUS_OK;
    return resp;
}

RpcMessage StorageDaemon::handle_delete_stripe(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::DELETE_STRIPE;
    ByteReader r(req.payload);

    uint64_t inode_id = 0;
    uint64_t stripe_id = 0;
    if (!r.get_u64(inode_id) || !r.get_u64(stripe_id)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(osd_mu_);
    stripe_cache_.erase(std::make_pair(inode_id, stripe_id));
    ::unlink(stripe_path(inode_id, stripe_id).c_str());

    resp.status = STATUS_OK;
    return resp;
}

// --- Timestamp-Bounded Stat Delta Query ---

RpcMessage StorageDaemon::handle_query_meta_deltas(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::QUERY_META_DELTAS;
    ByteReader r(req.payload);

    uint64_t inode_id = 0;
    uint64_t cutoff_ms = 0;
    if (!r.get_u64(inode_id) || !r.get_u64(cutoff_ms)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    uint64_t max_size = 0;
    uint64_t max_mtime = 0;
    {
        std::lock_guard<std::mutex> lk(osd_mu_);
        for (const auto& je : journal_) {
            if (je.inode_id == inode_id && je.mtime_ms < cutoff_ms) {
                if (je.size > max_size) max_size = je.size;
                if (je.mtime_ms > max_mtime) max_mtime = je.mtime_ms;
            }
        }
    }

    ByteWriter w;
    w.put_u64(max_size);
    w.put_u64(max_mtime);
    resp.status = STATUS_OK;
    resp.epoch = cluster_map().epoch;
    resp.payload = w.take();
    return resp;
}

// --- Multi-Paxos & PG Failure Reporting ---

RpcMessage StorageDaemon::handle_paxos_prepare(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::PAXOS_PREPARE;
    ByteReader r(req.payload);

    uint64_t ballot = 0;
    if (!r.get_u64(ballot)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(paxos_mu_);
    if (ballot >= promised_ballot_) {
        promised_ballot_ = ballot;
        ByteWriter w;
        w.put_u64(accepted_ballot_);
        w.put_u8(has_accepted_map_ ? 1 : 0);
        if (has_accepted_map_) {
            w.put_cluster_map(accepted_map_);
        }
        resp.status = STATUS_OK;
        resp.payload = w.take();
    } else {
        resp.status = STATUS_STALE_EPOCH;
    }
    return resp;
}

RpcMessage StorageDaemon::handle_paxos_accept(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::PAXOS_ACCEPT;
    ByteReader r(req.payload);

    uint64_t ballot = 0;
    ClusterMap proposed;
    if (!r.get_u64(ballot) || !r.get_cluster_map(proposed)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    std::lock_guard<std::mutex> lk(paxos_mu_);
    if (ballot >= promised_ballot_) {
        promised_ballot_ = ballot;
        accepted_ballot_ = ballot;
        accepted_map_ = proposed;
        has_accepted_map_ = true;
        resp.status = STATUS_OK;
        resp.epoch = proposed.epoch;
    } else {
        resp.status = STATUS_STALE_EPOCH;
    }
    return resp;
}

RpcMessage StorageDaemon::handle_paxos_commit(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::PAXOS_COMMIT;
    ByteReader r(req.payload);

    ClusterMap committed;
    if (!r.get_cluster_map(committed)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    update_cluster_map(committed);
    resp.status = STATUS_OK;
    resp.epoch = committed.epoch;
    return resp;
}

RpcMessage StorageDaemon::handle_pg_failure_report(const RpcMessage& req) {
    RpcMessage resp;
    resp.type = RpcType::PG_FAILURE_REPORT;
    ByteReader r(req.payload);

    uint32_t failed_node_id = 0;
    if (!r.get_u32(failed_node_id)) {
        resp.status = STATUS_EIO;
        return resp;
    }

    resp.status = propose_node_down(failed_node_id) ? STATUS_OK : STATUS_EIO;
    resp.epoch = cluster_map().epoch;
    return resp;
}

bool StorageDaemon::propose_node_down(uint32_t failed_node_id) {
    ClusterMap next_map = cluster_map();
    bool found = false;
    for (auto& n : next_map.nodes) {
        if (n.node_id == failed_node_id) {
            n.status = NodeStatus::DOWN;
            found = true;
            break;
        }
    }
    if (!found) return false;
    next_map.epoch += 1;

    uint64_t ballot = (next_map.epoch << 8) | (node_id_ & 0xff);

    // Phase 1: Prepare against acceptors (up to first 3 nodes)
    size_t quorum = std::min<size_t>(next_map.nodes.size(), 3) / 2 + 1;
    size_t promises = 1;  // Self promise
    for (const auto& n : next_map.nodes) {
        if (n.node_id == node_id_ || n.status != NodeStatus::UP) continue;
        ByteWriter w;
        w.put_u64(ballot);
        RpcMessage req;
        req.type = RpcType::PAXOS_PREPARE;
        req.epoch = next_map.epoch - 1;
        req.payload = w.take();
        RpcMessage resp;
        if (rpc_call(n.host, n.port, req, resp, 2000) && resp.status == STATUS_OK) {
            ++promises;
        }
    }
    if (promises < quorum) return false;

    // Phase 2: Accept(ballot, M_{e+1})
    size_t accepted = 1;  // Self accept
    for (const auto& n : next_map.nodes) {
        if (n.node_id == node_id_ || n.status != NodeStatus::UP) continue;
        ByteWriter w;
        w.put_u64(ballot);
        w.put_cluster_map(next_map);
        RpcMessage req;
        req.type = RpcType::PAXOS_ACCEPT;
        req.epoch = next_map.epoch;
        req.payload = w.take();
        RpcMessage resp;
        if (rpc_call(n.host, n.port, req, resp, 2000) && resp.status == STATUS_OK) {
            ++accepted;
        }
    }
    if (accepted < quorum) return false;

    // Phase 3: Commit(M_{e+1}) to self and all UP learners
    update_cluster_map(next_map);
    for (const auto& n : next_map.nodes) {
        if (n.node_id == node_id_ || n.status != NodeStatus::UP) continue;
        ByteWriter w;
        w.put_cluster_map(next_map);
        RpcMessage req;
        req.type = RpcType::PAXOS_COMMIT;
        req.epoch = next_map.epoch;
        req.payload = w.take();
        RpcMessage resp;
        rpc_call(n.host, n.port, req, resp, 2000);
    }
    return true;
}

// --- Sequential WAL & Truncate Journal Recovery ---

std::string StorageDaemon::truncate_journal_path() const {
    return data_dir_ + "/truncate_wal.log";
}

void StorageDaemon::recover_wal() {
    std::ifstream ifs(journal_path());
    if (!ifs) return;

    std::map<std::pair<uint32_t, uint64_t>, JournalEntry> pending;
    std::string op;
    while (ifs >> op) {
        if (op == "ADD") {
            JournalEntry e;
            ifs >> e.client_id >> e.client_write_id >> e.inode_id >> e.stripe_id
                >> e.size >> e.mtime_ms;
            struct stat st{};
            e.flushed_to_disk = (::stat(stripe_path(e.inode_id, e.stripe_id).c_str(), &st) == 0);
            pending[{e.client_id, e.client_write_id}] = e;
        } else if (op == "COMMIT") {
            uint32_t cid = 0;
            uint64_t wid = 0;
            ifs >> cid >> wid;
            pending.erase({cid, wid});
        }
    }

    std::lock_guard<std::mutex> lk(osd_mu_);
    for (const auto& kv : pending) {
        journal_.push_back(kv.second);
        ++recovered_wal_entries_;
    }
}

void StorageDaemon::recover_truncate_wal() {
    std::ifstream ifs(truncate_journal_path());
    if (!ifs) return;

    struct PendingTrunc {
        uint64_t parent_dir_id = 0;
        std::string name;
        uint64_t inode_id = 0;
        uint64_t new_size = 0;
        uint64_t mu_i = 0;
    };
    std::map<uint64_t, PendingTrunc> pending;
    std::string op;
    while (ifs >> op) {
        if (op == "TRUNCATE") {
            PendingTrunc t;
            ifs >> t.parent_dir_id >> t.name >> t.inode_id >> t.new_size >> t.mu_i;
            pending[t.mu_i] = t;
        } else if (op == "TRUNCATE_COMMIT") {
            uint64_t mu_i = 0;
            ifs >> mu_i;
            pending.erase(mu_i);
        }
    }

    ClusterMap m = cluster_map();
    for (const auto& kv : pending) {
        const auto& t = kv.second;
        uint64_t sid = t.new_size / m.stripe_size;
        uint64_t limit = t.new_size % m.stripe_size;
        uint32_t osd_id = crush_stripe_to_osd(t.inode_id, sid, m);
        const NodeInfo* node = m.find_node(osd_id);
        if (!node) continue;
        ByteWriter w;
        w.put_u64(t.inode_id);
        w.put_u64(sid);
        w.put_u64(limit);
        RpcMessage req;
        req.type = RpcType::TRUNCATE_STRIPE;
        req.epoch = m.epoch;
        req.payload = w.take();
        RpcMessage resp;
        rpc_call(node->host, node->port, req, resp, 2000);
    }
}

}  // namespace pfs
