#ifndef PFS_CRYPTO_H
#define PFS_CRYPTO_H

#include <cstdint>
#include <string>

#include "pfs_types.h"

namespace pfs {

// Computes a deterministic keyed HMAC-SHA256 hex digest (zero external deps).
std::string hmac_sha256_hex(const std::string& key, const std::string& message);

// Signs a per-stripe token with the Metanode's secret key.
std::string sign_token(const std::string& secret_key, const SignedToken& token);

// Verifies a signed token's HMAC signature.
bool verify_token(const std::string& secret_key, const SignedToken& token);

// Signs a client write delegation capability authorizing the OSD to commit (size, mtime).
std::string sign_delegation(const std::string& client_key,
                            uint32_t client_id,
                            uint64_t client_write_id,
                            uint64_t inode_id,
                            uint64_t stripe_id,
                            uint64_t size,
                            uint64_t mtime_ms);

bool verify_delegation(const std::string& client_key,
                       uint32_t client_id,
                       uint64_t client_write_id,
                       uint64_t inode_id,
                       uint64_t stripe_id,
                       uint64_t size,
                       uint64_t mtime_ms,
                       const std::string& signature_hex);

}  // namespace pfs

#endif  // PFS_CRYPTO_H
