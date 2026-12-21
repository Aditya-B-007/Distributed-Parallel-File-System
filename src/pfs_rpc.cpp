#include "pfs_rpc.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace pfs {

// --- ByteWriter ---

void ByteWriter::put_u8(uint8_t v) { buf_.push_back(v); }

void ByteWriter::put_u16(uint16_t v) {
    buf_.push_back(static_cast<uint8_t>((v >> 8) & 0xff));
    buf_.push_back(static_cast<uint8_t>(v & 0xff));
}

void ByteWriter::put_u32(uint32_t v) {
    for (int i = 3; i >= 0; --i) {
        buf_.push_back(static_cast<uint8_t>((v >> (i * 8)) & 0xff));
    }
}

void ByteWriter::put_i32(int32_t v) { put_u32(static_cast<uint32_t>(v)); }

void ByteWriter::put_u64(uint64_t v) {
    for (int i = 7; i >= 0; --i) {
        buf_.push_back(static_cast<uint8_t>((v >> (i * 8)) & 0xff));
    }
}

void ByteWriter::put_str(const std::string& s) {
    put_u32(static_cast<uint32_t>(s.size()));
    buf_.insert(buf_.end(), s.begin(), s.end());
}

void ByteWriter::put_bytes(const void* data, size_t len) {
    put_u32(static_cast<uint32_t>(len));
    const auto* p = static_cast<const uint8_t*>(data);
    buf_.insert(buf_.end(), p, p + len);
}

void ByteWriter::put_bytes(const std::vector<uint8_t>& b) {
    put_bytes(b.data(), b.size());
}

void ByteWriter::put_token(const SignedToken& t) {
    put_u64(t.inode_id);
    put_u64(t.stripe_id);
    put_u32(t.client_id);
    put_u32(t.issuer_node_id);
    put_u8(static_cast<uint8_t>(t.type));
    put_u64(t.epoch);
    put_u64(t.seq_num);
    put_u64(t.expire_ms);
    put_str(t.signature_hex);
}

void ByteWriter::put_meta(const FileMetadata& m) {
    put_u64(m.inode_id);
    put_u64(m.parent_dir_id);
    put_str(m.name);
    put_u8(m.is_dir ? 1 : 0);
    put_u32(m.mode);
    put_u64(m.size);
    put_u64(m.mtime_ms);
    put_u32(static_cast<uint32_t>(m.diverted_pgs.size()));
    for (const auto& kv : m.diverted_pgs) {
        put_u64(kv.first);
        put_u32(kv.second);
    }
}

void ByteWriter::put_cluster_map(const ClusterMap& cm) {
    put_u64(cm.epoch);
    put_u32(cm.num_pgs);
    put_u64(cm.stripe_size);
    put_u32(static_cast<uint32_t>(cm.nodes.size()));
    for (const auto& n : cm.nodes) {
        put_u32(n.node_id);
        put_str(n.host);
        put_u16(n.port);
        put_u32(n.weight);
        put_u8(static_cast<uint8_t>(n.status));
    }
}

// --- ByteReader ---

bool ByteReader::get_u8(uint8_t& v) {
    if (remaining() < 1) return false;
    v = data_[pos_++];
    return true;
}

bool ByteReader::get_u16(uint16_t& v) {
    if (remaining() < 2) return false;
    v = (uint16_t(data_[pos_]) << 8) | uint16_t(data_[pos_ + 1]);
    pos_ += 2;
    return true;
}

bool ByteReader::get_u32(uint32_t& v) {
    if (remaining() < 4) return false;
    v = (uint32_t(data_[pos_]) << 24) |
        (uint32_t(data_[pos_ + 1]) << 16) |
        (uint32_t(data_[pos_ + 2]) << 8) |
        uint32_t(data_[pos_ + 3]);
    pos_ += 4;
    return true;
}

bool ByteReader::get_i32(int32_t& v) {
    uint32_t u = 0;
    if (!get_u32(u)) return false;
    v = static_cast<int32_t>(u);
    return true;
}

bool ByteReader::get_u64(uint64_t& v) {
    if (remaining() < 8) return false;
    v = 0;
    for (int i = 0; i < 8; ++i) {
        v = (v << 8) | uint64_t(data_[pos_ + i]);
    }
    pos_ += 8;
    return true;
}

bool ByteReader::get_str(std::string& s) {
    uint32_t len = 0;
    if (!get_u32(len) || remaining() < len) return false;
    s.assign(reinterpret_cast<const char*>(data_ + pos_), len);
    pos_ += len;
    return true;
}

bool ByteReader::get_bytes(std::vector<uint8_t>& out) {
    uint32_t len = 0;
    if (!get_u32(len) || remaining() < len) return false;
    out.assign(data_ + pos_, data_ + pos_ + len);
    pos_ += len;
    return true;
}

bool ByteReader::get_token(SignedToken& t) {
    uint8_t type = 0;
    if (!get_u64(t.inode_id) || !get_u64(t.stripe_id) || !get_u32(t.client_id) ||
        !get_u32(t.issuer_node_id) || !get_u8(type) || !get_u64(t.epoch) ||
        !get_u64(t.seq_num) || !get_u64(t.expire_ms) || !get_str(t.signature_hex)) {
        return false;
    }
    t.type = static_cast<TokenType>(type);
    return true;
}

bool ByteReader::get_meta(FileMetadata& m) {
    uint8_t is_dir = 0;
    uint32_t n_div = 0;
    if (!get_u64(m.inode_id) || !get_u64(m.parent_dir_id) || !get_str(m.name) ||
        !get_u8(is_dir) || !get_u32(m.mode) || !get_u64(m.size) ||
        !get_u64(m.mtime_ms) || !get_u32(n_div)) {
        return false;
    }
    m.is_dir = (is_dir != 0);
    m.diverted_pgs.clear();
    for (uint32_t i = 0; i < n_div; ++i) {
        uint64_t stripe_id = 0;
        uint32_t pg_id = 0;
        if (!get_u64(stripe_id) || !get_u32(pg_id)) return false;
        m.diverted_pgs[stripe_id] = pg_id;
    }
    return true;
}

bool ByteReader::get_cluster_map(ClusterMap& cm) {
    uint32_t n_nodes = 0;
    if (!get_u64(cm.epoch) || !get_u32(cm.num_pgs) || !get_u64(cm.stripe_size) ||
        !get_u32(n_nodes)) {
        return false;
    }
    cm.nodes.clear();
    cm.nodes.reserve(n_nodes);
    for (uint32_t i = 0; i < n_nodes; ++i) {
        NodeInfo n;
        uint8_t st = 0;
        if (!get_u32(n.node_id) || !get_str(n.host) || !get_u16(n.port) ||
            !get_u32(n.weight) || !get_u8(st)) {
            return false;
        }
        n.status = static_cast<NodeStatus>(st);
        cm.nodes.push_back(n);
    }
    return true;
}

// --- Socket I/O ---

namespace {

bool write_all(int fd, const uint8_t* data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, data + sent, len - sent, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool read_all(int fd, uint8_t* data, size_t len) {
    size_t recvd = 0;
    while (recvd < len) {
        ssize_t n = ::recv(fd, data + recvd, len - recvd, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        recvd += static_cast<size_t>(n);
    }
    return true;
}

}  // namespace

bool send_rpc(int fd, const RpcMessage& msg) {
    ByteWriter hdr;
    hdr.put_u16(static_cast<uint16_t>(msg.type));
    hdr.put_i32(msg.status);
    hdr.put_u64(msg.epoch);
    hdr.put_u32(static_cast<uint32_t>(msg.payload.size()));
    if (!write_all(fd, hdr.data().data(), hdr.data().size())) return false;
    if (!msg.payload.empty()) {
        return write_all(fd, msg.payload.data(), msg.payload.size());
    }
    return true;
}

bool recv_rpc(int fd, RpcMessage& msg) {
    uint8_t raw_hdr[18];
    if (!read_all(fd, raw_hdr, sizeof(raw_hdr))) return false;
    ByteReader r(raw_hdr, sizeof(raw_hdr));
    uint16_t type = 0;
    uint32_t plen = 0;
    if (!r.get_u16(type) || !r.get_i32(msg.status) || !r.get_u64(msg.epoch) || !r.get_u32(plen)) {
        return false;
    }
    msg.type = static_cast<RpcType>(type);
    if (plen > 64 * 1024 * 1024) return false;  // sanity cap 64 MB
    msg.payload.resize(plen);
    if (plen > 0) {
        return read_all(fd, msg.payload.data(), plen);
    }
    return true;
}

bool rpc_call(const std::string& host, uint16_t port,
              const RpcMessage& req, RpcMessage& resp, int timeout_ms) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;

    if (timeout_ms > 0) {
        struct timeval tv{};
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd);
        return false;
    }

    if (::connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return false;
    }

    bool ok = send_rpc(fd, req) && recv_rpc(fd, resp);
    ::close(fd);
    return ok;
}

int create_listen_socket(const std::string& host, uint16_t port, uint16_t* out_port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    int opt = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd);
        return -1;
    }

    if (::bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    if (::listen(fd, 64) != 0) {
        ::close(fd);
        return -1;
    }

    if (out_port) {
        socklen_t len = sizeof(addr);
        if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&addr), &len) == 0) {
            *out_port = ntohs(addr.sin_port);
        }
    }
    return fd;
}

}  // namespace pfs
