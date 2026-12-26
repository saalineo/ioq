#define _POSIX_C_SOURCE 200809L

#include "ioq_uring_shim.h"

#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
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
