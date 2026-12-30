#ifndef IOQ_URING_SHIM_H
#define IOQ_URING_SHIM_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

#define IOQ_SHIM_VERSION 1

struct ioq_layout_info {
    /* struct io_uring_sqe */
    size_t sqe_size;
    size_t sqe_align;
    size_t sqe_off_opcode;
    size_t sqe_off_flags;
    size_t sqe_off_ioprio;
    size_t sqe_off_fd;
    size_t sqe_off_off;
    size_t sqe_off_addr;
    size_t sqe_off_len;
    size_t sqe_off_rw_flags;
    size_t sqe_off_user_data;
    size_t sqe_off_buf_index;
    size_t sqe_off_personality;
    size_t sqe_off_splice_fd_in;
    size_t sqe_off_addr3;
    size_t sqe_off_pad2;

    /* struct io_uring_cqe */
    size_t cqe_size;
    size_t cqe_align;
    size_t cqe_off_user_data;
    size_t cqe_off_res;
    size_t cqe_off_flags;

    /* struct io_sqring_offsets */
    size_t sqring_off_size;
    size_t sqring_off_align;
    size_t sqring_off_head;
    size_t sqring_off_tail;
    size_t sqring_off_ring_mask;
    size_t sqring_off_ring_entries;
    size_t sqring_off_flags;
    size_t sqring_off_dropped;
    size_t sqring_off_array;
    size_t sqring_off_resv1;
    size_t sqring_off_user_addr;

    /* struct io_cqring_offsets */
    size_t cqring_off_size;
    size_t cqring_off_align;
    size_t cqring_off_head;
    size_t cqring_off_tail;
    size_t cqring_off_ring_mask;
    size_t cqring_off_ring_entries;
    size_t cqring_off_overflow;
    size_t cqring_off_cqes;
    size_t cqring_off_flags;
    size_t cqring_off_resv1;
    size_t cqring_off_user_addr;

    /* struct io_uring_params */
    size_t params_size;
    size_t params_align;
    size_t params_off_sq_entries;
    size_t params_off_cq_entries;
    size_t params_off_flags;
    size_t params_off_sq_thread_cpu;
    size_t params_off_sq_thread_idle;
    size_t params_off_features;
    size_t params_off_wq_fd;
    size_t params_off_resv;
    size_t params_off_sq_off;
    size_t params_off_cq_off;

    /* struct iovec */
    size_t iovec_size;
    size_t iovec_align;
    size_t iovec_off_base;
    size_t iovec_off_len;
};

int ioq_shim_version(void);

/* Opaque struct io_uring lifecycle owned by C */
void *ioq_ring_alloc(void);
void ioq_ring_free(void *ring);
int ioq_ring_init(void *ring, unsigned entries, unsigned flags, unsigned cq_entries);
int ioq_ring_fd(const void *ring);

/* C ABI layout introspection for startup verification in Mojo */
int ioq_layout_check(struct ioq_layout_info *out);

void *ioq_alloc_aligned(size_t alignment, size_t size);
void ioq_free_aligned(void *ptr);

/* Provided buffer ring (IORING_REGISTER_PBUF_RING) helpers */
size_t ioq_buf_ring_bytes(unsigned entries);
void ioq_buf_ring_init(void *br);
void ioq_buf_ring_add(
    void *br,
    void *addr,
    unsigned int len,
    unsigned short bid,
    int mask,
    int buf_offset
);
void ioq_buf_ring_advance(void *br, int count);
uint16_t ioq_buf_ring_tail(const void *br);
int ioq_register_buf_ring(
    void *ring,
    void *br,
    unsigned entries,
    unsigned short bgid,
    unsigned flags
);
int ioq_unregister_buf_ring(void *ring, int bgid);

/* Multishot accept & recv helpers */
int ioq_sock_nonblock_cloexec(void);
void ioq_prep_multishot_accept(void *sqe, int fd, int flags);
void ioq_prep_recv_multishot(void *sqe, int sockfd, uint16_t bgid);

/* send, cancel, close helpers */
int ioq_msg_nosignal(void);
void ioq_prep_send(void *sqe, int sockfd, const void *buf, size_t len, int flags);
void ioq_prep_cancel64(void *sqe, uint64_t user_data, int flags);
void ioq_prep_cancel_all(void *sqe);
void ioq_prep_close(void *sqe, int fd);
void ioq_prep_msg_ring(
    void *sqe,
    int target_ring_fd,
    unsigned int len,
    uint64_t data,
    unsigned int flags
);

/* wait, overflow, and monotonic clock helpers */
uint64_t ioq_monotonic_ns(void);
int ioq_submit_and_wait_timeout(void *ring, void **cqe_out, uint64_t timeout_ns);
int ioq_cq_has_overflow(const void *ring);
unsigned ioq_cq_ready(const void *ring);

int ioq_open_rdonly(const char *path);
int ioq_open_rw_create_trunc(const char *path, int mode);
ssize_t ioq_write_fd(int fd, const void *buf, size_t len);
int ioq_close_fd(int fd);
int ioq_unlink_path(const char *path);
const char *ioq_strerror_neg(int neg_errno);

/* TCP socket & SIGINT helpers */
int ioq_tcp_listen(const char *ip, uint16_t port, int backlog, int *out_port);
int ioq_tcp_listen_reuseport(
    const char *ip,
    uint16_t port,
    int backlog,
    int *out_port
);
int ioq_sock_get_reuseaddr(int fd);
int ioq_sock_get_reuseport(int fd);
int ioq_tcp_connect(const char *ip, uint16_t port, int nonblock);
int ioq_tcp_set_nodelay(int fd, int enable);
int ioq_tcp_set_linger_rst(int fd);
int ioq_fd_set_sndbuf(int fd, int size);
int ioq_fd_set_rcvbuf(int fd, int size);
ssize_t ioq_fd_send(int fd, const void *buf, size_t len, int flags);
ssize_t ioq_fd_recv(int fd, void *buf, size_t len, int flags);
int ioq_fd_shutdown_wr(int fd);
int ioq_install_sigint_handler(void);
int ioq_sigint_received(void);
void ioq_reset_sigint(void);
int ioq_send_sigint_self(void);
int ioq_poll_rw(int fd, int events, int timeout_ms);
void ioq_sleep_ms(int ms);
int ioq_count_open_fds(void);

/* io-wq worker cap, fadvise, and /proc/self/task thread count helpers */
int ioq_register_iowq_max_workers(
    void *ring,
    unsigned int bounded,
    unsigned int unbounded
);
int ioq_fadvise_dontneed(int fd, off_t offset, off_t len);
int ioq_count_task_threads(void);

/* Pthread & CPU affinity helpers */
int ioq_cpu_count(void);
int ioq_current_cpu(void);
int ioq_thread_set_affinity(int core_id);
int ioq_thread_is_pinned_to(int core_id);
int ioq_thread_spawn(void *(*fn)(void *), void *arg, uint64_t *out_tid);
uint64_t ioq_thread_spawn_pinned(void *(*fn)(void *), void *arg, int core_id);
int ioq_thread_join(uint64_t tid, void **out_ret);

/* Startup barrier helpers */
void *ioq_barrier_alloc(unsigned int count);
void ioq_barrier_free(void *barrier);
int ioq_barrier_wait(void *barrier);

/* Atomic i32 flag helpers for cross-thread shutdown coordination */
int32_t *ioq_atomic_i32_alloc(int32_t initial);
void ioq_atomic_i32_free(int32_t *ptr);
int32_t ioq_atomic_i32_load(const int32_t *ptr);
void ioq_atomic_i32_store(int32_t *ptr, int32_t val);
int32_t ioq_atomic_i32_exchange(int32_t *ptr, int32_t val);

/* Control-ring MSG_RING broadcast helper */
int ioq_msg_ring_broadcast(
    const int32_t *ring_fds,
    int count,
    uint64_t user_data,
    uint32_t len
);

#ifdef __cplusplus
}
#endif

#endif /* IOQ_URING_SHIM_H */
