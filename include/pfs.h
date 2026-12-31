#ifndef PFS_H
#define PFS_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Simplified POSIX-like stat structure for PFS */
typedef struct pfs_stat {
    uint64_t inode_id;
    uint32_t mode;
    uint64_t size;
    uint64_t mtime_ms;
    int32_t  is_dir;
} pfs_stat_t;

typedef struct pfs_dirent {
    char     name[256];
    uint64_t inode_id;
    uint32_t mode;
    uint64_t size;
    uint64_t mtime_ms;
    int32_t  is_dir;
} pfs_dirent_t;

typedef struct pfs_dir pfs_dir_t;

/* Cluster initialization & shutdown */
int pfs_init(const char* config_path, uint32_t client_id, const char* secret_key);
int pfs_init_nodes(const char* const* host_ports, uint32_t num_nodes,
                   uint32_t num_pgs, uint32_t client_id, const char* secret_key);
void pfs_shutdown(void);

/* Core file operations */
int pfs_open(const char* path, int flags, uint32_t mode);
ssize_t pfs_read(int fd, void* buf, size_t count, off_t offset);
ssize_t pfs_write(int fd, const void* buf, size_t count, off_t offset);
int pfs_sync(int fd);
int pfs_close(int fd);

/* Metadata & truncate operations */
int pfs_stat(const char* path, pfs_stat_t* st);
int pfs_stat_bounded(const char* path, uint64_t cutoff_ms, pfs_stat_t* st);
int pfs_truncate(const char* path, off_t new_size);

/* Directory & lifecycle operations */
int pfs_mkdir(const char* path, uint32_t mode);
int pfs_rmdir(const char* path);
int pfs_unlink(const char* path);
pfs_dir_t* pfs_opendir(const char* path);
pfs_dirent_t* pfs_readdir(pfs_dir_t* dir);
int pfs_closedir(pfs_dir_t* dir);

#ifdef __cplusplus
}
#endif

#endif /* PFS_H */
