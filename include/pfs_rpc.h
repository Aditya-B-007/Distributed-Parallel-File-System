#ifndef PFS_RPC_H
#define PFS_RPC_H

#include <cstdint>
#include <string>
#include <vector>

#include "pfs_types.h"

namespace pfs {

// Binary serialization helpers for simple length-prefixed RPC payloads.
class ByteWriter {
public:
    void put_u8(uint8_t v);
    void put_u16(uint16_t v);
    void put_u32(uint32_t v);
    void put_i32(int32_t v);
    void put_u64(uint64_t v);
    void put_str(const std::string& s);
    void put_bytes(const void* data, size_t len);
    void put_bytes(const std::vector<uint8_t>& b);
    void put_token(const SignedToken& t);
    void put_meta(const FileMetadata& m);
    void put_cluster_map(const ClusterMap& cm);

    const std::vector<uint8_t>& data() const { return buf_; }
    std::vector<uint8_t> take() { return std::move(buf_); }

private:
    std::vector<uint8_t> buf_;
};

class ByteReader {
public:
    ByteReader(const uint8_t* data, size_t len) : data_(data), len_(len) {}
    explicit ByteReader(const std::vector<uint8_t>& buf) : data_(buf.data()), len_(buf.size()) {}

    bool get_u8(uint8_t& v);
    bool get_u16(uint16_t& v);
    bool get_u32(uint32_t& v);
    bool get_i32(int32_t& v);
    bool get_u64(uint64_t& v);
    bool get_str(std::string& s);
    bool get_bytes(std::vector<uint8_t>& out);
    bool get_token(SignedToken& t);
    bool get_meta(FileMetadata& m);
    bool get_cluster_map(ClusterMap& cm);

    size_t remaining() const { return len_ - pos_; }

private:
    const uint8_t* data_;
    size_t len_;
    size_t pos_ = 0;
};

struct RpcMessage {
    RpcType type = RpcType::PING;
    int32_t status = STATUS_OK;
    uint64_t epoch = 1;
    std::vector<uint8_t> payload;
};

// Low-level framed TCP send/recv helpers.
bool send_rpc(int fd, const RpcMessage& msg);
bool recv_rpc(int fd, RpcMessage& msg);

// Opens a TCP connection to host:port, sends one RPC, reads the response, and closes.
bool rpc_call(const std::string& host, uint16_t port,
              const RpcMessage& req, RpcMessage& resp, int timeout_ms = 5000);

// Creates a listening TCP socket bound to host:port (port 0 for ephemeral).
int create_listen_socket(const std::string& host, uint16_t port, uint16_t* out_port = nullptr);

}  // namespace pfs

#endif  // PFS_RPC_H
