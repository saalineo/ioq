#define _GNU_SOURCE
#define _POSIX_C_SOURCE 200809L

#include "ioq_uring_shim.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

/* Compile-time ABI checks against system liburing headers */
_Static_assert(sizeof(struct io_uring_sqe) == 64, "io_uring_sqe size must be 64");
_Static_assert(_Alignof(struct io_uring_sqe) == 8, "io_uring_sqe align must be 8");
_Static_assert(offsetof(struct io_uring_sqe, opcode) == 0, "sqe.opcode offset");
_Static_assert(offsetof(struct io_uring_sqe, flags) == 1, "sqe.flags offset");
_Static_assert(offsetof(struct io_uring_sqe, fd) == 4, "sqe.fd offset");
_Static_assert(offsetof(struct io_uring_sqe, off) == 8, "sqe.off offset");
_Static_assert(offsetof(struct io_uring_sqe, addr) == 16, "sqe.addr offset");
_Static_assert(offsetof(struct io_uring_sqe, len) == 24, "sqe.len offset");
_Static_assert(offsetof(struct io_uring_sqe, user_data) == 32, "sqe.user_data offset");
_Static_assert(offsetof(struct io_uring_sqe, buf_index) == 40, "sqe.buf_index offset");

_Static_assert(sizeof(struct io_uring_cqe) == 16, "io_uring_cqe size must be 16");
_Static_assert(_Alignof(struct io_uring_cqe) == 8, "io_uring_cqe align must be 8");
_Static_assert(offsetof(struct io_uring_cqe, user_data) == 0, "cqe.user_data offset");
_Static_assert(offsetof(struct io_uring_cqe, res) == 8, "cqe.res offset");
_Static_assert(offsetof(struct io_uring_cqe, flags) == 12, "cqe.flags offset");

_Static_assert(sizeof(struct io_sqring_offsets) == 40, "io_sqring_offsets size must be 40");
_Static_assert(sizeof(struct io_cqring_offsets) == 40, "io_cqring_offsets size must be 40");
_Static_assert(sizeof(struct io_uring_params) == 120, "io_uring_params size must be 120");
_Static_assert(_Alignof(struct io_uring_params) == 8, "io_uring_params align must be 8");
_Static_assert(offsetof(struct io_uring_params, sq_off) == 40, "params.sq_off offset");
_Static_assert(offsetof(struct io_uring_params, cq_off) == 80, "params.cq_off offset");
_Static_assert(sizeof(struct iovec) == 16, "iovec size must be 16");

int ioq_shim_version(void) {
    return IOQ_SHIM_VERSION;
}

void *ioq_ring_alloc(void) {
    return calloc(1, sizeof(struct io_uring));
}

void ioq_ring_free(void *ring) {
    free(ring);
}

int ioq_ring_init(void *ring, unsigned entries, unsigned flags, unsigned cq_entries) {
    if (!ring || entries == 0) {
        return -EINVAL;
    }

    struct io_uring_params params;
    memset(&params, 0, sizeof(params));
    params.flags = flags
        | IORING_SETUP_CQSIZE
        | IORING_SETUP_SINGLE_ISSUER
        | IORING_SETUP_DEFER_TASKRUN;
    params.cq_entries = (cq_entries > 0) ? cq_entries : (entries * 2u);

    return io_uring_queue_init_params(entries, (struct io_uring *)ring, &params);
}

int ioq_ring_fd(const void *ring) {
    if (!ring) {
        return -1;
    }
    return ((const struct io_uring *)ring)->ring_fd;
}

int ioq_layout_check(struct ioq_layout_info *out) {
    if (!out) {
        return -1;
    }

    /* struct io_uring_sqe */
    out->sqe_size = sizeof(struct io_uring_sqe);
    out->sqe_align = _Alignof(struct io_uring_sqe);
    out->sqe_off_opcode = offsetof(struct io_uring_sqe, opcode);
    out->sqe_off_flags = offsetof(struct io_uring_sqe, flags);
    out->sqe_off_ioprio = offsetof(struct io_uring_sqe, ioprio);
    out->sqe_off_fd = offsetof(struct io_uring_sqe, fd);
    out->sqe_off_off = offsetof(struct io_uring_sqe, off);
    out->sqe_off_addr = offsetof(struct io_uring_sqe, addr);
    out->sqe_off_len = offsetof(struct io_uring_sqe, len);
    out->sqe_off_rw_flags = offsetof(struct io_uring_sqe, rw_flags);
    out->sqe_off_user_data = offsetof(struct io_uring_sqe, user_data);
    out->sqe_off_buf_index = offsetof(struct io_uring_sqe, buf_index);
    out->sqe_off_personality = offsetof(struct io_uring_sqe, personality);
    out->sqe_off_splice_fd_in = offsetof(struct io_uring_sqe, splice_fd_in);
    out->sqe_off_addr3 = offsetof(struct io_uring_sqe, addr3);
    out->sqe_off_pad2 = offsetof(struct io_uring_sqe, __pad2);

    /* struct io_uring_cqe */
    out->cqe_size = sizeof(struct io_uring_cqe);
    out->cqe_align = _Alignof(struct io_uring_cqe);
    out->cqe_off_user_data = offsetof(struct io_uring_cqe, user_data);
    out->cqe_off_res = offsetof(struct io_uring_cqe, res);
    out->cqe_off_flags = offsetof(struct io_uring_cqe, flags);

    /* struct io_sqring_offsets */
    out->sqring_off_size = sizeof(struct io_sqring_offsets);
    out->sqring_off_align = _Alignof(struct io_sqring_offsets);
    out->sqring_off_head = offsetof(struct io_sqring_offsets, head);
    out->sqring_off_tail = offsetof(struct io_sqring_offsets, tail);
    out->sqring_off_ring_mask = offsetof(struct io_sqring_offsets, ring_mask);
    out->sqring_off_ring_entries = offsetof(struct io_sqring_offsets, ring_entries);
    out->sqring_off_flags = offsetof(struct io_sqring_offsets, flags);
    out->sqring_off_dropped = offsetof(struct io_sqring_offsets, dropped);
    out->sqring_off_array = offsetof(struct io_sqring_offsets, array);
    out->sqring_off_resv1 = offsetof(struct io_sqring_offsets, resv1);
    out->sqring_off_user_addr = offsetof(struct io_sqring_offsets, user_addr);

    /* struct io_cqring_offsets */
    out->cqring_off_size = sizeof(struct io_cqring_offsets);
    out->cqring_off_align = _Alignof(struct io_cqring_offsets);
    out->cqring_off_head = offsetof(struct io_cqring_offsets, head);
    out->cqring_off_tail = offsetof(struct io_cqring_offsets, tail);
    out->cqring_off_ring_mask = offsetof(struct io_cqring_offsets, ring_mask);
    out->cqring_off_ring_entries = offsetof(struct io_cqring_offsets, ring_entries);
    out->cqring_off_overflow = offsetof(struct io_cqring_offsets, overflow);
    out->cqring_off_cqes = offsetof(struct io_cqring_offsets, cqes);
    out->cqring_off_flags = offsetof(struct io_cqring_offsets, flags);
    out->cqring_off_resv1 = offsetof(struct io_cqring_offsets, resv1);
    out->cqring_off_user_addr = offsetof(struct io_cqring_offsets, user_addr);

    /* struct io_uring_params */
    out->params_size = sizeof(struct io_uring_params);
    out->params_align = _Alignof(struct io_uring_params);
    out->params_off_sq_entries = offsetof(struct io_uring_params, sq_entries);
    out->params_off_cq_entries = offsetof(struct io_uring_params, cq_entries);
    out->params_off_flags = offsetof(struct io_uring_params, flags);
    out->params_off_sq_thread_cpu = offsetof(struct io_uring_params, sq_thread_cpu);
    out->params_off_sq_thread_idle = offsetof(struct io_uring_params, sq_thread_idle);
    out->params_off_features = offsetof(struct io_uring_params, features);
    out->params_off_wq_fd = offsetof(struct io_uring_params, wq_fd);
    out->params_off_resv = offsetof(struct io_uring_params, resv);
    out->params_off_sq_off = offsetof(struct io_uring_params, sq_off);
    out->params_off_cq_off = offsetof(struct io_uring_params, cq_off);

    /* struct iovec */
    out->iovec_size = sizeof(struct iovec);
    out->iovec_align = _Alignof(struct iovec);
    out->iovec_off_base = offsetof(struct iovec, iov_base);
    out->iovec_off_len = offsetof(struct iovec, iov_len);

    return 0;
}

void *ioq_alloc_aligned(size_t alignment, size_t size) {
    void *ptr = NULL;
    if (posix_memalign(&ptr, alignment, size) != 0) {
        return NULL;
    }
    memset(ptr, 0, size);
    return ptr;
}

void ioq_free_aligned(void *ptr) {
    free(ptr);
}

size_t ioq_buf_ring_bytes(unsigned entries) {
    size_t raw = (size_t)entries * sizeof(struct io_uring_buf);
    return raw < 4096u ? 4096u : raw;
}

void ioq_buf_ring_init(void *br) {
    io_uring_buf_ring_init((struct io_uring_buf_ring *)br);
}

void ioq_buf_ring_add(
    void *br,
    void *addr,
    unsigned int len,
    unsigned short bid,
    int mask,
    int buf_offset
) {
    io_uring_buf_ring_add(
        (struct io_uring_buf_ring *)br,
        addr,
        len,
        bid,
        mask,
        buf_offset
    );
}

void ioq_buf_ring_advance(void *br, int count) {
    io_uring_buf_ring_advance((struct io_uring_buf_ring *)br, count);
}

uint16_t ioq_buf_ring_tail(const void *br) {
    return ((const struct io_uring_buf_ring *)br)->tail;
}

int ioq_register_buf_ring(
    void *ring,
    void *br,
    unsigned entries,
    unsigned short bgid,
    unsigned flags
) {
    if (!ring || !br || entries == 0) {
        return -EINVAL;
    }
    struct io_uring_buf_reg reg;
    memset(&reg, 0, sizeof(reg));
    reg.ring_addr = (uint64_t)(uintptr_t)br;
    reg.ring_entries = entries;
    reg.bgid = bgid;
    reg.flags = (uint16_t)flags;
    return io_uring_register_buf_ring((struct io_uring *)ring, &reg, 0);
}

int ioq_unregister_buf_ring(void *ring, int bgid) {
    if (!ring) {
        return -EINVAL;
    }
    return io_uring_unregister_buf_ring((struct io_uring *)ring, bgid);
}

int ioq_sock_nonblock_cloexec(void) {
    return SOCK_NONBLOCK | SOCK_CLOEXEC;
}

void ioq_prep_multishot_accept(void *sqe, int fd, int flags) {
    struct io_uring_sqe *s = (struct io_uring_sqe *)sqe;
    io_uring_prep_multishot_accept(s, fd, NULL, NULL, flags);
    s->flags = 0; /* IOSQE_NONE */
}

void ioq_prep_recv_multishot(void *sqe, int sockfd, uint16_t bgid) {
    struct io_uring_sqe *s = (struct io_uring_sqe *)sqe;
    io_uring_prep_recv_multishot(s, sockfd, NULL, 0, 0);
    s->flags |= IOSQE_BUFFER_SELECT;
    s->buf_group = bgid;
}

int ioq_msg_nosignal(void) {
    return MSG_NOSIGNAL;
}

void ioq_prep_send(void *sqe, int sockfd, const void *buf, size_t len, int flags) {
    io_uring_prep_send((struct io_uring_sqe *)sqe, sockfd, buf, len, flags);
}

void ioq_prep_cancel64(void *sqe, uint64_t user_data, int flags) {
    io_uring_prep_cancel64((struct io_uring_sqe *)sqe, user_data, flags);
}

void ioq_prep_cancel_all(void *sqe) {
    io_uring_prep_cancel(
        (struct io_uring_sqe *)sqe,
        NULL,
        IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL
    );
}

void ioq_prep_close(void *sqe, int fd) {
    io_uring_prep_close((struct io_uring_sqe *)sqe, fd);
}

void ioq_prep_msg_ring(
    void *sqe,
    int target_ring_fd,
    unsigned int len,
    uint64_t data,
    unsigned int flags
) {
    io_uring_prep_msg_ring(
        (struct io_uring_sqe *)sqe,
        target_ring_fd,
        len,
        data,
        flags
    );
}

uint64_t ioq_monotonic_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

int ioq_submit_and_wait_timeout(void *ring, void **cqe_out, uint64_t timeout_ns) {
    struct __kernel_timespec ts;
    ts.tv_sec = (long long)(timeout_ns / 1000000000ULL);
    ts.tv_nsec = (long long)(timeout_ns % 1000000000ULL);
    struct io_uring_cqe *cqe = NULL;
    int rc = io_uring_submit_and_wait_timeout(
        (struct io_uring *)ring, &cqe, 1, &ts, NULL
    );
    if (cqe_out) {
        *cqe_out = cqe;
    }
    return rc;
}

int ioq_cq_has_overflow(const void *ring) {
    const struct io_uring *r = (const struct io_uring *)ring;
    if (!r || !r->sq.kflags) {
        return 0;
    }
    return (*r->sq.kflags & IORING_SQ_CQ_OVERFLOW) != 0 ? 1 : 0;
}

unsigned ioq_cq_ready(const void *ring) {
    return io_uring_cq_ready((const struct io_uring *)ring);
}

int ioq_open_rdonly(const char *path) {
    int fd = open(path, O_RDONLY);
    return fd < 0 ? -errno : fd;
}

int ioq_open_rw_create_trunc(const char *path, int mode) {
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, (mode_t)mode);
    return fd < 0 ? -errno : fd;
}

ssize_t ioq_write_fd(int fd, const void *buf, size_t len) {
    const uint8_t *p = (const uint8_t *)buf;
    size_t total = 0;
    while (total < len) {
        ssize_t n = write(fd, p + total, len - total);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -errno;
        }
        total += (size_t)n;
    }
    return (ssize_t)total;
}

int ioq_close_fd(int fd) {
    return close(fd) < 0 ? -errno : 0;
}

int ioq_unlink_path(const char *path) {
    return unlink(path) < 0 ? -errno : 0;
}

const char *ioq_strerror_neg(int neg_errno) {
    int err = neg_errno < 0 ? -neg_errno : neg_errno;
    return strerror(err);
}

static volatile sig_atomic_t g_sigint_received = 0;

static void ioq_sigint_handler(int signo) {
    (void)signo;
    g_sigint_received = 1;
}

int ioq_install_sigint_handler(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = ioq_sigint_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    if (sigaction(SIGINT, &sa, NULL) != 0) {
        return -errno;
    }
    return 0;
}

int ioq_sigint_received(void) {
    return g_sigint_received != 0 ? 1 : 0;
}

void ioq_reset_sigint(void) {
    g_sigint_received = 0;
}

int ioq_send_sigint_self(void) {
    return kill(getpid(), SIGINT) < 0 ? -errno : 0;
}

static int ioq_tcp_listen_impl(
    const char *ip,
    uint16_t port,
    int backlog,
    int *out_port,
    int reuseport
) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return -errno;
    }

    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        int err = -errno;
        close(fd);
        return err;
    }
    if (reuseport) {
        if (setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0) {
            int err = -errno;
            close(fd);
            return err;
        }
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (!ip || ip[0] == '\0') {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else {
        if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
            close(fd);
            return -EINVAL;
        }
    }

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        int err = -errno;
        close(fd);
        return err;
    }

    if (listen(fd, backlog > 0 ? backlog : 128) < 0) {
        int err = -errno;
        close(fd);
        return err;
    }

    if (out_port) {
        struct sockaddr_in bound;
        socklen_t len = sizeof(bound);
        if (getsockname(fd, (struct sockaddr *)&bound, &len) == 0) {
            *out_port = (int)ntohs(bound.sin_port);
        } else {
            *out_port = (int)port;
        }
    }
    return fd;
}

int ioq_tcp_listen(const char *ip, uint16_t port, int backlog, int *out_port) {
    return ioq_tcp_listen_impl(ip, port, backlog, out_port, 0);
}

int ioq_tcp_listen_reuseport(
    const char *ip,
    uint16_t port,
    int backlog,
    int *out_port
) {
    return ioq_tcp_listen_impl(ip, port, backlog, out_port, 1);
}

static int ioq_sock_get_bool_opt(int fd, int optname) {
    int val = 0;
    socklen_t len = sizeof(val);
    if (getsockopt(fd, SOL_SOCKET, optname, &val, &len) < 0) {
        return -errno;
    }
    return val != 0 ? 1 : 0;
}

int ioq_sock_get_reuseaddr(int fd) {
    return ioq_sock_get_bool_opt(fd, SO_REUSEADDR);
}

int ioq_sock_get_reuseport(int fd) {
    return ioq_sock_get_bool_opt(fd, SO_REUSEPORT);
}

int ioq_tcp_connect(const char *ip, uint16_t port, int nonblock) {
    int type = SOCK_STREAM | SOCK_CLOEXEC | (nonblock ? SOCK_NONBLOCK : 0);
    int fd = socket(AF_INET, type, 0);
    if (fd < 0) {
        return -errno;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip ? ip : "127.0.0.1", &addr.sin_addr) != 1) {
        close(fd);
        return -EINVAL;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        if (!(nonblock && errno == EINPROGRESS)) {
            int err = -errno;
            close(fd);
            return err;
        }
    }
    return fd;
}

int ioq_tcp_set_nodelay(int fd, int enable) {
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enable, sizeof(enable)) < 0
        ? -errno
        : 0;
}

int ioq_tcp_set_linger_rst(int fd) {
    struct linger l;
    l.l_onoff = 1;
    l.l_linger = 0;
    return setsockopt(fd, SOL_SOCKET, SO_LINGER, &l, sizeof(l)) < 0
        ? -errno
        : 0;
}

int ioq_fd_set_sndbuf(int fd, int size) {
    return setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) < 0
        ? -errno
        : 0;
}

int ioq_fd_set_rcvbuf(int fd, int size) {
    return setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &size, sizeof(size)) < 0
        ? -errno
        : 0;
}

ssize_t ioq_fd_send(int fd, const void *buf, size_t len, int flags) {
    ssize_t n = send(fd, buf, len, flags | MSG_NOSIGNAL);
    return n < 0 ? -errno : n;
}

ssize_t ioq_fd_recv(int fd, void *buf, size_t len, int flags) {
    ssize_t n = recv(fd, buf, len, flags);
    return n < 0 ? -errno : n;
}

int ioq_fd_shutdown_wr(int fd) {
    return shutdown(fd, SHUT_WR) < 0 ? -errno : 0;
}

int ioq_poll_rw(int fd, int events, int timeout_ms) {
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = 0;
    if (events & 1) pfd.events |= POLLIN;
    if (events & 2) pfd.events |= POLLOUT;
    pfd.revents = 0;
    int rc = poll(&pfd, 1, timeout_ms);
    if (rc < 0) return -errno;
    if (rc == 0) return 0;
    int out = 0;
    if (pfd.revents & POLLIN) out |= 1;
    if (pfd.revents & POLLOUT) out |= 2;
    if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) out |= 4;
    return out;
}

void ioq_sleep_ms(int ms) {
    if (ms <= 0) return;
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

int ioq_count_open_fds(void) {
    DIR *d = opendir("/proc/self/fd");
    if (!d) {
        return -errno;
    }
    int dfd = dirfd(d);
    int count = 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] < '0' || ent->d_name[0] > '9') {
            continue;
        }
        int fd = atoi(ent->d_name);
        if (fd == dfd) {
            continue;
        }
        count++;
    }
    closedir(d);
    return count;
}

int ioq_register_iowq_max_workers(
    void *ring,
    unsigned int bounded,
    unsigned int unbounded
) {
    unsigned int values[2] = { bounded, unbounded };
    return io_uring_register_iowq_max_workers((struct io_uring *)ring, values);
}

int ioq_fadvise_dontneed(int fd, off_t offset, off_t len) {
    int rc = posix_fadvise(fd, offset, len, POSIX_FADV_DONTNEED);
    return rc == 0 ? 0 : -rc;
}

int ioq_count_task_threads(void) {
    DIR *d = opendir("/proc/self/task");
    if (!d) {
        return -errno;
    }
    int count = 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] < '0' || ent->d_name[0] > '9') {
            continue;
        }
        count++;
    }
    closedir(d);
    return count;
}

typedef struct ioq_spawn_ctx {
    void *(*fn)(void *);
    void *arg;
    int core_id;
} ioq_spawn_ctx_t;

static void *ioq_pinned_trampoline(void *raw_ctx) {
    ioq_spawn_ctx_t *ctx = (ioq_spawn_ctx_t *)raw_ctx;
    void *(*fn)(void *) = ctx->fn;
    void *arg = ctx->arg;
    int core_id = ctx->core_id;
    free(ctx);

    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpuset), &cpuset);
    if (rc != 0) {
        fprintf(
            stderr,
            "ioq_pinned_trampoline: pthread_setaffinity_np(core=%d) failed: %d\n",
            core_id,
            rc
        );
        abort();
    }

    return fn(arg);
}

int ioq_cpu_count(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    if (n < 1) {
        return errno != 0 ? -errno : -EINVAL;
    }
    return (int)n;
}

int ioq_current_cpu(void) {
    int cpu = sched_getcpu();
    if (cpu < 0) {
        return -errno;
    }
    return cpu;
}

int ioq_thread_set_affinity(int core_id) {
    if (core_id < 0 || core_id >= CPU_SETSIZE) {
        return -EINVAL;
    }
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpuset), &cpuset);
    return rc == 0 ? 0 : -rc;
}

int ioq_thread_is_pinned_to(int core_id) {
    if (core_id < 0 || core_id >= CPU_SETSIZE) {
        return -EINVAL;
    }
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    int rc = pthread_getaffinity_np(pthread_self(), sizeof(cpuset), &cpuset);
    if (rc != 0) {
        return -rc;
    }
    return (CPU_COUNT(&cpuset) == 1 && CPU_ISSET(core_id, &cpuset)) ? 1 : 0;
}

int ioq_thread_spawn(void *(*fn)(void *), void *arg, uint64_t *out_tid) {
    if (!fn || !out_tid) {
        return -EINVAL;
    }
    pthread_t tid = 0;
    int rc = pthread_create(&tid, NULL, fn, arg);
    if (rc != 0) {
        return -rc;
    }
    *out_tid = (uint64_t)tid;
    return 0;
}

uint64_t ioq_thread_spawn_pinned(void *(*fn)(void *), void *arg, int core_id) {
    if (!fn || core_id < 0 || core_id >= CPU_SETSIZE) {
        return 0;
    }
    ioq_spawn_ctx_t *ctx = (ioq_spawn_ctx_t *)malloc(sizeof(ioq_spawn_ctx_t));
    if (!ctx) {
        return 0;
    }
    ctx->fn = fn;
    ctx->arg = arg;
    ctx->core_id = core_id;

    pthread_attr_t attr;
    int rc = pthread_attr_init(&attr);
    if (rc != 0) {
        free(ctx);
        return 0;
    }

    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    rc = pthread_attr_setaffinity_np(&attr, sizeof(cpuset), &cpuset);
    if (rc != 0) {
        pthread_attr_destroy(&attr);
        free(ctx);
        return 0;
    }

    pthread_t tid = 0;
    rc = pthread_create(&tid, &attr, ioq_pinned_trampoline, ctx);
    pthread_attr_destroy(&attr);
    if (rc != 0) {
        free(ctx);
        return 0;
    }
    return (uint64_t)tid;
}

int ioq_thread_join(uint64_t tid, void **out_ret) {
    if (tid == 0) {
        return -EINVAL;
    }
    int rc = pthread_join((pthread_t)tid, out_ret);
    return rc == 0 ? 0 : -rc;
}

void *ioq_barrier_alloc(unsigned int count) {
    if (count == 0) {
        return NULL;
    }
    pthread_barrier_t *b = (pthread_barrier_t *)malloc(sizeof(pthread_barrier_t));
    if (!b) {
        return NULL;
    }
    int rc = pthread_barrier_init(b, NULL, count);
    if (rc != 0) {
        free(b);
        return NULL;
    }
    return b;
}

void ioq_barrier_free(void *barrier) {
    if (!barrier) {
        return;
    }
    pthread_barrier_t *b = (pthread_barrier_t *)barrier;
    pthread_barrier_destroy(b);
    free(b);
}

int ioq_barrier_wait(void *barrier) {
    if (!barrier) {
        return -EINVAL;
    }
    int rc = pthread_barrier_wait((pthread_barrier_t *)barrier);
    if (rc == PTHREAD_BARRIER_SERIAL_THREAD) {
        return 1;
    }
    if (rc == 0) {
        return 0;
    }
    return -rc;
}

int32_t *ioq_atomic_i32_alloc(int32_t initial) {
    int32_t *ptr = (int32_t *)malloc(sizeof(int32_t));
    if (!ptr) {
        return NULL;
    }
    __atomic_store_n(ptr, initial, __ATOMIC_RELAXED);
    return ptr;
}

void ioq_atomic_i32_free(int32_t *ptr) {
    free(ptr);
}

int32_t ioq_atomic_i32_load(const int32_t *ptr) {
    if (!ptr) {
        return 0;
    }
    return __atomic_load_n(ptr, __ATOMIC_ACQUIRE);
}

void ioq_atomic_i32_store(int32_t *ptr, int32_t val) {
    if (!ptr) {
        return;
    }
    __atomic_store_n(ptr, val, __ATOMIC_RELEASE);
}

int32_t ioq_atomic_i32_exchange(int32_t *ptr, int32_t val) {
    if (!ptr) {
        return 0;
    }
    return __atomic_exchange_n(ptr, val, __ATOMIC_ACQ_REL);
}

int ioq_msg_ring_broadcast(
    const int32_t *ring_fds,
    int count,
    uint64_t user_data,
    uint32_t len
) {
    if (!ring_fds || count <= 0) {
        return 0;
    }
    unsigned entries = 1;
    while ((int)entries < count) {
        entries <<= 1;
    }
    if (entries < 4) {
        entries = 4;
    }

    struct io_uring ring;
    int rc = io_uring_queue_init(entries, &ring, 0);
    if (rc < 0) {
        return rc;
    }

    int submitted_targets = 0;
    for (int i = 0; i < count; i++) {
        if (ring_fds[i] < 0) {
            continue;
        }
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
        if (!sqe) {
            int sub = io_uring_submit(&ring);
            if (sub < 0) {
                io_uring_queue_exit(&ring);
                return sub;
            }
            sqe = io_uring_get_sqe(&ring);
            if (!sqe) {
                io_uring_queue_exit(&ring);
                return -EBUSY;
            }
        }
        io_uring_prep_msg_ring(sqe, ring_fds[i], len, user_data, 0);
        io_uring_sqe_set_data64(sqe, (uint64_t)(i + 1));
        submitted_targets++;
    }

    int first_err = 0;
    if (submitted_targets > 0) {
        int sub = io_uring_submit_and_wait(&ring, (unsigned)submitted_targets);
        if (sub < 0) {
            io_uring_queue_exit(&ring);
            return sub;
        }
        int seen = 0;
        while (seen < submitted_targets) {
            struct io_uring_cqe *cqe = NULL;
            int wrc = io_uring_wait_cqe(&ring, &cqe);
            if (wrc < 0) {
                if (wrc == -EINTR) {
                    continue;
                }
                io_uring_queue_exit(&ring);
                return wrc;
            }
            if (cqe->res < 0 && first_err == 0) {
                first_err = cqe->res;
            }
            io_uring_cqe_seen(&ring, cqe);
            seen++;
        }
    }

    io_uring_queue_exit(&ring);
    return first_err;
}
