#include "pfs.h"

#include <fcntl.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include "pfs_crush.h"
#include "pfs_crypto.h"
#include "pfs_rpc.h"
#include "pfs_types.h"

struct pfs_dir {
    std::vector<pfs_dirent_t> entries;
    size_t cursor = 0;
};

namespace {

using namespace pfs;

struct OpenFile {
    uint64_t parent_dir_id = ROOT_DIR_ID;
    FileMetadata meta;
    SignedToken write_token;
    std::map<uint64_t, SignedToken> pr_tokens;
    int flags = 0;
};

struct ClientState {
    std::mutex mu;
    bool initialized = false;
    uint32_t client_id = 1;
    std::string secret_key;
    ClusterMap map;
    std::atomic<uint64_t> next_write_id{1};
    int next_fd = 3;
    std::map<int, OpenFile> open_files;
};

ClientState g_cli;

uint64_t now_ms() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

// Splits "/a/b/c" into parent path components {"a","b"} and leaf "c".
bool split_path(const std::string& path, std::vector<std::string>& parents, std::string& leaf) {
    parents.clear();
    leaf.clear();
    std::vector<std::string> parts;
    std::istringstream iss(path);
    std::string tok;
    while (std::getline(iss, tok, '/')) {
        if (!tok.empty()) parts.push_back(tok);
    }
    if (parts.empty()) return false;
    leaf = parts.back();
    parts.pop_back();
    parents = std::move(parts);
    return true;
}

const NodeInfo* node_for_dir(uint64_t dir_id, const ClusterMap& map) {
    return map.find_node(crush_dir_to_osd(dir_id, map));
}

const NodeInfo* node_for_stripe(const FileMetadata& meta, uint64_t stripe_id, const ClusterMap& map) {
    auto it = meta.diverted_pgs.find(stripe_id);
    if (it != meta.diverted_pgs.end()) {
        return map.find_node(crush_pg_to_osd(it->second, map));
    }
    return map.find_node(crush_stripe_to_osd(meta.inode_id, stripe_id, map));
}

// Resolves a directory path starting from ROOT_DIR_ID using 1-hop CRUSH stat RPCs.
int resolve_dir_id(const std::vector<std::string>& parts, const ClusterMap& map, uint64_t& out_dir_id) {
    uint64_t cur_dir = ROOT_DIR_ID;
    for (const auto& name : parts) {
        const NodeInfo* meta_node = node_for_dir(cur_dir, map);
        if (!meta_node) return STATUS_EIO;

        ByteWriter w;
        w.put_u64(cur_dir);
        w.put_str(name);

        RpcMessage req;
        req.type = RpcType::STAT;
        req.epoch = map.epoch;
        req.payload = w.take();

        RpcMessage resp;
        if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
            return STATUS_ETIMEDOUT;
        }
        if (resp.status != STATUS_OK) return resp.status;

        ByteReader r(resp.payload);
        FileMetadata m;
        if (!r.get_meta(m)) return STATUS_EIO;
        if (!m.is_dir) return STATUS_ENOTDIR;
        cur_dir = m.inode_id;
    }
    out_dir_id = cur_dir;
    return STATUS_OK;
}

bool ensure_pr_token(OpenFile& of, uint64_t stripe_id, const ClusterMap& map,
                     uint32_t client_id, SignedToken& out_tok) {
    auto it = of.pr_tokens.find(stripe_id);
    if (it != of.pr_tokens.end()) {
        out_tok = it->second;
        return true;
    }

    const NodeInfo* meta_node = node_for_dir(of.parent_dir_id, map);
    if (!meta_node) return false;

    ByteWriter w;
    w.put_u64(of.meta.inode_id);
    w.put_u64(stripe_id);
    w.put_u32(client_id);

    RpcMessage req;
    req.type = RpcType::REQUEST_PR_TOKEN;
    req.epoch = map.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000) ||
        resp.status != STATUS_OK) {
        return false;
    }

    ByteReader r(resp.payload);
    if (!r.get_token(out_tok)) return false;
    of.pr_tokens[stripe_id] = out_tok;
    return true;
}

}  // namespace

extern "C" {

int pfs_init_nodes(const char* const* host_ports, uint32_t num_nodes,
                   uint32_t num_pgs, uint32_t client_id, const char* secret_key) {
    if (!host_ports || num_nodes == 0 || !secret_key) return STATUS_EIO;
    std::lock_guard<std::mutex> lk(g_cli.mu);
    g_cli.map = ClusterMap{};
    g_cli.map.epoch = 1;
    g_cli.map.num_pgs = num_pgs == 0 ? DEFAULT_NUM_PGS : num_pgs;
    g_cli.map.stripe_size = DEFAULT_STRIPE_SIZE;
    g_cli.client_id = client_id;
    g_cli.secret_key = secret_key;

    for (uint32_t i = 0; i < num_nodes; ++i) {
        std::string hp = host_ports[i];
        auto colon = hp.rfind(':');
        if (colon == std::string::npos) return STATUS_EIO;
        NodeInfo n;
        n.node_id = i;
        n.host = hp.substr(0, colon);
        n.port = static_cast<uint16_t>(std::stoul(hp.substr(colon + 1)));
        n.weight = 100;
        n.status = NodeStatus::UP;
        g_cli.map.nodes.push_back(n);
    }

    g_cli.initialized = true;
    return STATUS_OK;
}

int pfs_init(const char* /*config_path*/, uint32_t client_id, const char* secret_key) {
    const char* default_nodes[] = {"127.0.0.1:9000"};
    return pfs_init_nodes(default_nodes, 1, DEFAULT_NUM_PGS, client_id, secret_key);
}

void pfs_shutdown(void) {
    std::lock_guard<std::mutex> lk(g_cli.mu);
    g_cli.open_files.clear();
    g_cli.initialized = false;
}

int pfs_open(const char* path, int flags, uint32_t mode) {
    if (!path) return STATUS_ENOENT;
    std::vector<std::string> parents;
    std::string leaf;
    if (!split_path(path, parents, leaf)) return STATUS_ENOENT;

    ClusterMap map_copy;
    uint32_t client_id = 0;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
        client_id = g_cli.client_id;
    }

    uint64_t parent_dir_id = ROOT_DIR_ID;
    int rc = resolve_dir_id(parents, map_copy, parent_dir_id);
    if (rc != STATUS_OK) return rc;

    const NodeInfo* meta_node = node_for_dir(parent_dir_id, map_copy);
    if (!meta_node) return STATUS_EIO;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_str(leaf);
    w.put_i32(flags);
    w.put_u32(mode);
    w.put_u32(client_id);

    RpcMessage req;
    req.type = RpcType::OPEN;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
        return STATUS_ETIMEDOUT;
    }
    if (resp.status != STATUS_OK) return resp.status;

    ByteReader r(resp.payload);
    OpenFile of;
    of.parent_dir_id = parent_dir_id;
    of.flags = flags;
    if (!r.get_meta(of.meta) || !r.get_token(of.write_token)) {
        return STATUS_EIO;
    }

    std::lock_guard<std::mutex> lk(g_cli.mu);
    int fd = g_cli.next_fd++;
    g_cli.open_files[fd] = std::move(of);
    return fd;
}

ssize_t pfs_write(int fd, const void* buf, size_t count, off_t offset) {
    if (!buf || offset < 0) return STATUS_EIO;
    if (count == 0) return 0;

    OpenFile of;
    ClusterMap map_copy;
    uint32_t client_id = 0;
    std::string secret;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        auto it = g_cli.open_files.find(fd);
        if (it == g_cli.open_files.end()) return STATUS_ENOENT;
        of = it->second;
        map_copy = g_cli.map;
        client_id = g_cli.client_id;
        secret = g_cli.secret_key;
    }

    const uint8_t* src = static_cast<const uint8_t*>(buf);
    size_t remaining = count;
    uint64_t cur_off = static_cast<uint64_t>(offset);
    uint64_t stripe_sz = map_copy.stripe_size;
    size_t total_written = 0;

    while (remaining > 0) {
        uint64_t stripe_id = cur_off / stripe_sz;
        uint64_t stripe_off = cur_off % stripe_sz;
        size_t chunk = std::min<size_t>(remaining, static_cast<size_t>(stripe_sz - stripe_off));

        const NodeInfo* osd = node_for_stripe(of.meta, stripe_id, map_copy);
        if (!osd) return STATUS_EIO;

        uint64_t wid = g_cli.next_write_id.fetch_add(1);
        uint64_t new_size = cur_off + chunk;
        uint64_t ts = now_ms();
        std::string del_sig = sign_delegation(secret, client_id, wid,
                                              of.meta.inode_id, stripe_id, new_size, ts);

        ByteWriter w;
        w.put_u64(of.parent_dir_id);
        w.put_u64(of.meta.inode_id);
        w.put_u64(stripe_id);
        w.put_u64(stripe_off);
        w.put_u64(new_size);
        w.put_u64(ts);
        w.put_u32(client_id);
        w.put_u64(wid);
        w.put_token(of.write_token);
        w.put_str(del_sig);
        w.put_bytes(src, chunk);

        RpcMessage req;
        req.type = RpcType::WRITE_STRIPE;
        req.epoch = map_copy.epoch;
        req.payload = w.take();

        RpcMessage resp;
        if (!rpc_call(osd->host, osd->port, req, resp, 5000)) {
            return total_written > 0 ? static_cast<ssize_t>(total_written) : STATUS_ETIMEDOUT;
        }
        // GRACE period load balancing: divert new stripe allocation to an alternative PG.
        if (resp.status == STATUS_GRACE) {
            ByteReader gr(resp.payload);
            uint64_t ttl_ms = 0;
            uint32_t orig_pg = 0;
            if (gr.get_u64(ttl_ms) && gr.get_u32(orig_pg)) {
                uint32_t diverted_pg = crush_select_diverted_pg(orig_pg, osd->node_id, map_copy);
                const NodeInfo* alt_osd = map_copy.find_node(crush_pg_to_osd(diverted_pg, map_copy));
                if (alt_osd && rpc_call(alt_osd->host, alt_osd->port, req, resp, 5000) &&
                    resp.status == STATUS_OK) {
                    std::lock_guard<std::mutex> lk(g_cli.mu);
                    auto it = g_cli.open_files.find(fd);
                    if (it != g_cli.open_files.end()) {
                        it->second.meta.diverted_pgs[stripe_id] = diverted_pg;
                    }
                    of.meta.diverted_pgs[stripe_id] = diverted_pg;
                }
            }
        }
        if (resp.status != STATUS_OK) {
            return total_written > 0 ? static_cast<ssize_t>(total_written) : resp.status;
        }

        src += chunk;
        cur_off += chunk;
        remaining -= chunk;
        total_written += chunk;
    }

    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        auto it = g_cli.open_files.find(fd);
        if (it != g_cli.open_files.end() && cur_off > it->second.meta.size) {
            it->second.meta.size = cur_off;
        }
    }

    return static_cast<ssize_t>(total_written);
}

ssize_t pfs_read(int fd, void* buf, size_t count, off_t offset) {
    if (!buf || offset < 0) return STATUS_EIO;
    if (count == 0) return 0;

    OpenFile of;
    ClusterMap map_copy;
    uint32_t client_id = 0;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        auto it = g_cli.open_files.find(fd);
        if (it == g_cli.open_files.end()) return STATUS_ENOENT;
        of = it->second;
        map_copy = g_cli.map;
        client_id = g_cli.client_id;
    }

    uint8_t* dst = static_cast<uint8_t*>(buf);
    size_t remaining = count;
    uint64_t cur_off = static_cast<uint64_t>(offset);
    uint64_t stripe_sz = map_copy.stripe_size;
    size_t total_read = 0;

    while (remaining > 0) {
        uint64_t stripe_id = cur_off / stripe_sz;
        uint64_t stripe_off = cur_off % stripe_sz;
        size_t chunk = std::min<size_t>(remaining, static_cast<size_t>(stripe_sz - stripe_off));

        SignedToken pr_tok;
        if (!ensure_pr_token(of, stripe_id, map_copy, client_id, pr_tok)) {
            return total_read > 0 ? static_cast<ssize_t>(total_read) : STATUS_EIO;
        }

        const NodeInfo* osd = node_for_stripe(of.meta, stripe_id, map_copy);
        if (!osd) return STATUS_EIO;

        ByteWriter w;
        w.put_u64(of.meta.inode_id);
        w.put_u64(stripe_id);
        w.put_u64(stripe_off);
        w.put_u64(chunk);
        w.put_token(pr_tok);

        RpcMessage req;
        req.type = RpcType::READ_STRIPE;
        req.epoch = map_copy.epoch;
        req.payload = w.take();

        RpcMessage resp;
        if (!rpc_call(osd->host, osd->port, req, resp, 5000)) {
            return total_read > 0 ? static_cast<ssize_t>(total_read) : STATUS_ETIMEDOUT;
        }
        if (resp.status != STATUS_OK) {
            return total_read > 0 ? static_cast<ssize_t>(total_read) : resp.status;
        }

        ByteReader r(resp.payload);
        std::vector<uint8_t> data;
        if (!r.get_bytes(data)) return STATUS_EIO;
        if (data.empty()) break;

        std::memcpy(dst, data.data(), data.size());
        dst += data.size();
        cur_off += data.size();
        remaining -= data.size();
        total_read += data.size();

        if (data.size() < chunk) break;  // EOF within stripe
    }

    return static_cast<ssize_t>(total_read);
}

int pfs_sync(int /*fd*/) {
    // Writes are already flushed synchronously in Stage 2 before COMMIT returns.
    return STATUS_OK;
}

int pfs_close(int fd) {
    // Purely local cleanup in client RAM — cannot fail over the network.
    std::lock_guard<std::mutex> lk(g_cli.mu);
    g_cli.open_files.erase(fd);
    return STATUS_OK;
}

int pfs_stat(const char* path, pfs_stat_t* st) {
    if (!path || !st) return STATUS_EIO;
    if (std::strcmp(path, "/") == 0) {
        st->inode_id = ROOT_DIR_ID;
        st->mode = 0755;
        st->size = 0;
        st->mtime_ms = 0;
        st->is_dir = 1;
        return STATUS_OK;
    }

    std::vector<std::string> parents;
    std::string leaf;
    if (!split_path(path, parents, leaf)) return STATUS_ENOENT;

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
    }

    uint64_t parent_dir_id = ROOT_DIR_ID;
    int rc = resolve_dir_id(parents, map_copy, parent_dir_id);
    if (rc != STATUS_OK) return rc;

    const NodeInfo* meta_node = node_for_dir(parent_dir_id, map_copy);
    if (!meta_node) return STATUS_EIO;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_str(leaf);

    RpcMessage req;
    req.type = RpcType::STAT;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
        return STATUS_ETIMEDOUT;
    }
    if (resp.status != STATUS_OK) return resp.status;

    ByteReader r(resp.payload);
    FileMetadata m;
    if (!r.get_meta(m)) return STATUS_EIO;

    st->inode_id = m.inode_id;
    st->mode = m.mode;
    st->size = m.size;
    st->mtime_ms = m.mtime_ms;
    st->is_dir = m.is_dir ? 1 : 0;
    return STATUS_OK;
}

int pfs_stat_bounded(const char* path, uint64_t cutoff_ms, pfs_stat_t* st) {
    int rc = pfs_stat(path, st);
    if (rc != STATUS_OK || st->is_dir) return rc;

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
    }

    uint64_t num_stripes = (st->size + map_copy.stripe_size - 1) / map_copy.stripe_size;
    if (num_stripes == 0) num_stripes = 1;
    for (uint64_t sid = 0; sid < num_stripes; ++sid) {
        const NodeInfo* osd = map_copy.find_node(crush_stripe_to_osd(st->inode_id, sid, map_copy));
        if (!osd) return STATUS_EIO;

        ByteWriter w;
        w.put_u64(st->inode_id);
        w.put_u64(cutoff_ms);

        RpcMessage req;
        req.type = RpcType::QUERY_META_DELTAS;
        req.epoch = map_copy.epoch;
        req.payload = w.take();

        RpcMessage resp;
        if (!rpc_call(osd->host, osd->port, req, resp, 5000)) {
            return STATUS_ETIMEDOUT;
        }
        if (resp.status != STATUS_OK) return resp.status;

        ByteReader r(resp.payload);
        uint64_t d_size = 0;
        uint64_t d_mtime = 0;
        if (!r.get_u64(d_size) || !r.get_u64(d_mtime)) return STATUS_EIO;
        if (d_size > st->size) st->size = d_size;
        if (d_mtime > st->mtime_ms) st->mtime_ms = d_mtime;
    }
    return STATUS_OK;
}

int pfs_truncate(const char* path, off_t new_size) {
    if (!path || new_size < 0) return STATUS_EIO;
    std::vector<std::string> parents;
    std::string leaf;
    if (!split_path(path, parents, leaf)) return STATUS_ENOENT;

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
    }

    uint64_t parent_dir_id = ROOT_DIR_ID;
    int rc = resolve_dir_id(parents, map_copy, parent_dir_id);
    if (rc != STATUS_OK) return rc;

    const NodeInfo* meta_node = node_for_dir(parent_dir_id, map_copy);
    if (!meta_node) return STATUS_EIO;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_str(leaf);
    w.put_u64(static_cast<uint64_t>(new_size));

    RpcMessage req;
    req.type = RpcType::TRUNCATE;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
        return STATUS_ETIMEDOUT;
    }
    return resp.status;
}

int pfs_mkdir(const char* path, uint32_t mode) {
    if (!path) return STATUS_ENOENT;
    std::vector<std::string> parents;
    std::string leaf;
    if (!split_path(path, parents, leaf)) return STATUS_EEXIST;

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
    }

    uint64_t parent_dir_id = ROOT_DIR_ID;
    int rc = resolve_dir_id(parents, map_copy, parent_dir_id);
    if (rc != STATUS_OK) return rc;

    const NodeInfo* meta_node = node_for_dir(parent_dir_id, map_copy);
    if (!meta_node) return STATUS_EIO;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_str(leaf);
    w.put_u32(mode);

    RpcMessage req;
    req.type = RpcType::MKDIR;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
        return STATUS_ETIMEDOUT;
    }
    return resp.status;
}

int pfs_rmdir(const char* path) {
    if (!path) return STATUS_ENOENT;
    std::vector<std::string> parents;
    std::string leaf;
    if (!split_path(path, parents, leaf)) return STATUS_EIO;

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
    }

    uint64_t parent_dir_id = ROOT_DIR_ID;
    int rc = resolve_dir_id(parents, map_copy, parent_dir_id);
    if (rc != STATUS_OK) return rc;

    const NodeInfo* meta_node = node_for_dir(parent_dir_id, map_copy);
    if (!meta_node) return STATUS_EIO;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_str(leaf);

    RpcMessage req;
    req.type = RpcType::RMDIR;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
        return STATUS_ETIMEDOUT;
    }
    return resp.status;
}

int pfs_unlink(const char* path) {
    if (!path) return STATUS_ENOENT;
    std::vector<std::string> parents;
    std::string leaf;
    if (!split_path(path, parents, leaf)) return STATUS_ENOENT;

    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return STATUS_EIO;
        map_copy = g_cli.map;
    }

    uint64_t parent_dir_id = ROOT_DIR_ID;
    int rc = resolve_dir_id(parents, map_copy, parent_dir_id);
    if (rc != STATUS_OK) return rc;

    const NodeInfo* meta_node = node_for_dir(parent_dir_id, map_copy);
    if (!meta_node) return STATUS_EIO;

    ByteWriter w;
    w.put_u64(parent_dir_id);
    w.put_str(leaf);

    RpcMessage req;
    req.type = RpcType::UNLINK;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000)) {
        return STATUS_ETIMEDOUT;
    }
    return resp.status;
}

pfs_dir_t* pfs_opendir(const char* path) {
    if (!path) return nullptr;
    ClusterMap map_copy;
    {
        std::lock_guard<std::mutex> lk(g_cli.mu);
        if (!g_cli.initialized) return nullptr;
        map_copy = g_cli.map;
    }

    uint64_t dir_id = ROOT_DIR_ID;
    if (std::strcmp(path, "/") != 0) {
        std::vector<std::string> parents;
        std::string leaf;
        if (!split_path(path, parents, leaf)) return nullptr;
        parents.push_back(leaf);
        if (resolve_dir_id(parents, map_copy, dir_id) != STATUS_OK) return nullptr;
    }

    const NodeInfo* meta_node = node_for_dir(dir_id, map_copy);
    if (!meta_node) return nullptr;

    ByteWriter w;
    w.put_u64(dir_id);

    RpcMessage req;
    req.type = RpcType::OPENDIR;
    req.epoch = map_copy.epoch;
    req.payload = w.take();

    RpcMessage resp;
    if (!rpc_call(meta_node->host, meta_node->port, req, resp, 5000) ||
        resp.status != STATUS_OK) {
        return nullptr;
    }

    ByteReader r(resp.payload);
    uint32_t count = 0;
    if (!r.get_u32(count)) return nullptr;

    auto* dir = new pfs_dir_t();
    dir->entries.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
        FileMetadata m;
        if (!r.get_meta(m)) {
            delete dir;
            return nullptr;
        }
        pfs_dirent_t ent{};
        std::strncpy(ent.name, m.name.c_str(), sizeof(ent.name) - 1);
        ent.inode_id = m.inode_id;
        ent.mode = m.mode;
        ent.size = m.size;
        ent.mtime_ms = m.mtime_ms;
        ent.is_dir = m.is_dir ? 1 : 0;
        dir->entries.push_back(ent);
    }
    return dir;
}

pfs_dirent_t* pfs_readdir(pfs_dir_t* dir) {
    // Operates 100% locally in client RAM.
    if (!dir || dir->cursor >= dir->entries.size()) return nullptr;
    return &dir->entries[dir->cursor++];
}

int pfs_closedir(pfs_dir_t* dir) {
    delete dir;
    return STATUS_OK;
}

}  // extern "C"
