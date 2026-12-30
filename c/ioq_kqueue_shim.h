#ifndef IOQ_KQUEUE_SHIM_H
#define IOQ_KQUEUE_SHIM_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Flat C-ABI event struct returned by ioq_kq_wait */
struct ioq_kq_event {
    uint64_t ident;
    uint64_t udata;
    int64_t data;
    int32_t filter;
    uint32_t flags;
    uint32_t fflags;
    int32_t err;
};

/* Filter & flag constants exposed portably to Mojo */
#define IOQ_KQ_FILTER_READ   (-1)
#define IOQ_KQ_FILTER_WRITE  (-2)
#define IOQ_KQ_FILTER_USER   (-10)
#define IOQ_KQ_FLAG_EOF      0x8000u
#define IOQ_KQ_FLAG_ERROR    0x4000u

int ioq_kq_is_supported(void);
int ioq_kq_create(void);
int ioq_kq_close(int kq);
int ioq_fd_set_nonblock(int fd);

int ioq_kq_register_read(int kq, int fd, uint64_t udata, int oneshot);
int ioq_kq_register_write(int kq, int fd, uint64_t udata, int oneshot);
int ioq_kq_delete_filter(int kq, int fd, int32_t filter);

int ioq_kq_register_user_wakeup(int kq, uint64_t ident);
int ioq_kq_trigger_user_wakeup(int kq, uint64_t ident);

int ioq_kq_wait(
    int kq,
    struct ioq_kq_event *out_events,
    int max_events,
    uint64_t timeout_ns
);

/* Non-blocking POSIX I/O & socket helpers for readiness-to-completion */
int ioq_kq_accept(int listener_fd);
ssize_t ioq_kq_recv(int fd, void *buf, size_t len);
ssize_t ioq_kq_send(int fd, const void *buf, size_t len);
ssize_t ioq_kq_pread(int fd, void *buf, size_t len, uint64_t offset);
ssize_t ioq_kq_pwrite(int fd, const void *buf, size_t len, uint64_t offset);
int ioq_kq_fsync(int fd, int datasync);

/* Bounded file I/O worker pool for pread/pwrite/fsync/F_FULLFSYNC */
#define IOQ_KQ_FILE_READ  1
#define IOQ_KQ_FILE_WRITE 2
#define IOQ_KQ_FILE_SYNC  3

struct ioq_kq_file_cqe {
    uint64_t token;
    int64_t res;
    int32_t err;
    int32_t _pad;
};

void *ioq_kq_file_pool_create(
    int kq_fd,
    uint64_t wake_ident,
    int num_threads,
    int queue_cap
);
void ioq_kq_file_pool_destroy(void *pool);
int ioq_kq_file_pool_submit(
    void *pool,
    uint64_t token,
    int op_kind,
    int fd,
    void *buf,
    size_t length,
    uint64_t offset,
    int datasync
);
int ioq_kq_file_pool_drain_cqes(
    void *pool,
    struct ioq_kq_file_cqe *out_cqes,
    int max_cqes
);
int ioq_kq_file_pool_cancel_queued(void *pool, uint64_t token);
int ioq_kq_file_pool_cancel_all_and_drain(void *pool, uint64_t timeout_ns);

#ifdef __cplusplus
}
#endif

#endif /* IOQ_KQUEUE_SHIM_H */
