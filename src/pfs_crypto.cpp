#include "pfs_crypto.h"

#include <array>
#include <cstring>
#include <iomanip>
#include <sstream>

namespace pfs {

namespace {

// Self-contained SHA-256 implementation (FIPS 180-4) so there are zero external deps.
class Sha256 {
public:
    Sha256() { reset(); }

    void reset() {
        h_[0] = 0x6a09e667;
        h_[1] = 0xbb67ae85;
        h_[2] = 0x3c6ef372;
        h_[3] = 0xa54ff53a;
        h_[4] = 0x510e527f;
        h_[5] = 0x9b05688c;
        h_[6] = 0x1f83d9ab;
        h_[7] = 0x5be0cd19;
        bit_len_ = 0;
        buf_len_ = 0;
    }

    void update(const uint8_t* data, size_t len) {
        for (size_t i = 0; i < len; ++i) {
            buf_[buf_len_++] = data[i];
            if (buf_len_ == 64) {
                compress(buf_);
                bit_len_ += 512;
                buf_len_ = 0;
            }
        }
    }

    std::array<uint8_t, 32> finalize() {
        size_t i = buf_len_;
        buf_[i++] = 0x80;
        if (i > 56) {
            while (i < 64) buf_[i++] = 0x00;
            compress(buf_);
            i = 0;
        }
        while (i < 56) buf_[i++] = 0x00;

        bit_len_ += static_cast<uint64_t>(buf_len_) * 8;
        for (int j = 7; j >= 0; --j) {
            buf_[56 + (7 - j)] = static_cast<uint8_t>((bit_len_ >> (j * 8)) & 0xff);
        }
        compress(buf_);

        std::array<uint8_t, 32> out{};
        for (int j = 0; j < 8; ++j) {
            out[j * 4 + 0] = static_cast<uint8_t>((h_[j] >> 24) & 0xff);
            out[j * 4 + 1] = static_cast<uint8_t>((h_[j] >> 16) & 0xff);
            out[j * 4 + 2] = static_cast<uint8_t>((h_[j] >> 8) & 0xff);
            out[j * 4 + 3] = static_cast<uint8_t>(h_[j] & 0xff);
        }
        return out;
    }

private:
    static inline uint32_t rotr(uint32_t x, uint32_t n) {
        return (x >> n) | (x << (32 - n));
    }

    void compress(const uint8_t block[64]) {
        static constexpr uint32_t k[64] = {
            0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
            0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
            0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
            0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
            0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
            0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
            0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
            0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
        };

        uint32_t w[64];
        for (int i = 0; i < 16; ++i) {
            w[i] = (uint32_t(block[i * 4]) << 24) |
                   (uint32_t(block[i * 4 + 1]) << 16) |
                   (uint32_t(block[i * 4 + 2]) << 8) |
                   uint32_t(block[i * 4 + 3]);
        }
        for (int i = 16; i < 64; ++i) {
            uint32_t s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
            uint32_t s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16] + s0 + w[i - 7] + s1;
        }

        uint32_t a = h_[0], b = h_[1], c = h_[2], d = h_[3];
        uint32_t e = h_[4], f = h_[5], g = h_[6], h = h_[7];

        for (int i = 0; i < 64; ++i) {
            uint32_t S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
            uint32_t ch = (e & f) ^ ((~e) & g);
            uint32_t temp1 = h + S1 + ch + k[i] + w[i];
            uint32_t S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
            uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
            uint32_t temp2 = S0 + maj;

            h = g; g = f; f = e; e = d + temp1;
            d = c; c = b; b = a; a = temp1 + temp2;
        }

        h_[0] += a; h_[1] += b; h_[2] += c; h_[3] += d;
        h_[4] += e; h_[5] += f; h_[6] += g; h_[7] += h;
    }

    uint32_t h_[8]{};
    uint64_t bit_len_ = 0;
    uint8_t buf_[64]{};
    size_t buf_len_ = 0;
};

std::string to_hex(const std::array<uint8_t, 32>& bytes) {
    std::ostringstream oss;
    oss << std::hex << std::setfill('0');
    for (uint8_t b : bytes) {
        oss << std::setw(2) << static_cast<int>(b);
    }
    return oss.str();
}

std::string token_payload(const SignedToken& t) {
    std::ostringstream oss;
    oss << t.inode_id << '|' << t.stripe_id << '|' << t.client_id << '|'
        << t.issuer_node_id << '|' << static_cast<int>(t.type) << '|'
        << t.epoch << '|' << t.seq_num << '|' << t.expire_ms;
    return oss.str();
}

std::string delegation_payload(uint32_t client_id,
                               uint64_t client_write_id,
                               uint64_t inode_id,
                               uint64_t stripe_id,
                               uint64_t size,
                               uint64_t mtime_ms) {
    std::ostringstream oss;
    oss << "DEL|" << client_id << '|' << client_write_id << '|'
        << inode_id << '|' << stripe_id << '|' << size << '|' << mtime_ms;
    return oss.str();
}

}  // namespace

std::string hmac_sha256_hex(const std::string& key, const std::string& message) {
    std::array<uint8_t, 64> key_block{};
    if (key.size() > 64) {
        Sha256 h;
        h.update(reinterpret_cast<const uint8_t*>(key.data()), key.size());
        auto digest = h.finalize();
        std::memcpy(key_block.data(), digest.data(), digest.size());
    } else {
        std::memcpy(key_block.data(), key.data(), key.size());
    }

    std::array<uint8_t, 64> ipad{}, opad{};
    for (size_t i = 0; i < 64; ++i) {
        ipad[i] = key_block[i] ^ 0x36;
        opad[i] = key_block[i] ^ 0x5c;
    }

    Sha256 inner;
    inner.update(ipad.data(), ipad.size());
    inner.update(reinterpret_cast<const uint8_t*>(message.data()), message.size());
    auto inner_digest = inner.finalize();

    Sha256 outer;
    outer.update(opad.data(), opad.size());
    outer.update(inner_digest.data(), inner_digest.size());
    return to_hex(outer.finalize());
}

std::string sign_token(const std::string& secret_key, const SignedToken& token) {
    return hmac_sha256_hex(secret_key, token_payload(token));
}

bool verify_token(const std::string& secret_key, const SignedToken& token) {
    return !token.signature_hex.empty() &&
           sign_token(secret_key, token) == token.signature_hex;
}

std::string sign_delegation(const std::string& client_key,
                            uint32_t client_id,
                            uint64_t client_write_id,
                            uint64_t inode_id,
                            uint64_t stripe_id,
                            uint64_t size,
                            uint64_t mtime_ms) {
    return hmac_sha256_hex(
        client_key,
        delegation_payload(client_id, client_write_id, inode_id, stripe_id, size, mtime_ms));
}

bool verify_delegation(const std::string& client_key,
                       uint32_t client_id,
                       uint64_t client_write_id,
                       uint64_t inode_id,
                       uint64_t stripe_id,
                       uint64_t size,
                       uint64_t mtime_ms,
                       const std::string& signature_hex) {
    return !signature_hex.empty() &&
           sign_delegation(client_key, client_id, client_write_id,
                           inode_id, stripe_id, size, mtime_ms) == signature_hex;
}

}  // namespace pfs
