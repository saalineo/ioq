#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <liburing.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

enum {
    OP_ACCEPT = 1,
    OP_RECV   = 2,
    OP_SEND   = 3,
    OP_CLOSE  = 4,
};

static inline uint64_t pack_ud(uint8_t op, uint32_t idx) {
    return ((uint64_t)op << 56) | (uint64_t)idx;
}

static inline uint8_t ud_op(uint64_t ud) {
    return (uint8_t)(ud >> 56);
}

static inline uint32_t ud_idx(uint64_t ud) {
    return (uint32_t)(ud & 0xFFFFFFFFu);
}

typedef struct {
    uint16_t bid;
    uint16_t offset;
    uint16_t len;
} pending_chunk_t;

typedef struct {
    int fd;
    bool recv_active;
    bool recv_paused;
    bool send_in_flight;
    bool eof;
    bool closing;
    bool closed;
    pending_chunk_t *queue;
    size_t q_head;
    size_t q_tail;
    size_t q_cap;
} conn_t;

static volatile sig_atomic_t g_stop = 0;

static void on_sigint(int sig) {
    (void)sig;
    g_stop = 1;
}

static int create_listener(const char *ip, uint16_t port, int backlog) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;

    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        int err = -errno;
        close(fd);
        return err;
    }
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        close(fd);
        return -EINVAL;
    }

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        int err = -errno;
        close(fd);
        return err;
    }
    if (listen(fd, backlog) < 0) {
        int err = -errno;
        close(fd);
        return err;
    }
    return fd;
}

static struct io_uring_sqe *get_sqe_flush(struct io_uring *ring, struct io_uring_buf_ring *br, int *br_pending) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        if (*br_pending > 0) {
            io_uring_buf_ring_advance(br, *br_pending);
            *br_pending = 0;
        }
        io_uring_submit_and_get_events(ring);
        sqe = io_uring_get_sqe(ring);
    }
    return sqe;
}

static void return_buf(
    struct io_uring_buf_ring *br,
    uint8_t *slab,
    size_t chunk_size,
    uint16_t bid,
    int mask,
    int *br_pending
) {
    io_uring_buf_ring_add(
        br,
        slab + (size_t)bid * chunk_size,
        (unsigned)chunk_size,
        bid,
        mask,
        *br_pending
    );
    (*br_pending)++;
}

static void conn_push_chunk(conn_t *c, uint16_t bid, uint16_t len) {
    size_t count = c->q_tail - c->q_head;
    if (count == c->q_cap) {
        size_t new_cap = c->q_cap ? c->q_cap * 2 : 8;
        pending_chunk_t *nq = malloc(new_cap * sizeof(pending_chunk_t));
        if (!nq) abort();
        for (size_t i = 0; i < count; i++) {
            nq[i] = c->queue[(c->q_head + i) % c->q_cap];
        }
        free(c->queue);
        c->queue = nq;
        c->q_head = 0;
        c->q_tail = count;
        c->q_cap = new_cap;
    }
    c->queue[c->q_tail % c->q_cap] = (pending_chunk_t){ .bid = bid, .offset = 0, .len = len };
    c->q_tail++;
}

static void try_start_send(
    struct io_uring *ring,
    struct io_uring_buf_ring *br,
    int *br_pending,
    uint8_t *slab,
    size_t chunk_size,
    conn_t *c,
    uint32_t idx
) {
    if (c->send_in_flight || c->closing || c->closed) return;
    if (c->q_head == c->q_tail) return;

    struct io_uring_sqe *sqe = get_sqe_flush(ring, br, br_pending);
    if (!sqe) return;

    pending_chunk_t *front = &c->queue[c->q_head % c->q_cap];
    const uint8_t *ptr = slab + (size_t)front->bid * chunk_size + front->offset;
    io_uring_prep_send(sqe, c->fd, ptr, front->len, MSG_NOSIGNAL);
    io_uring_sqe_set_data64(sqe, pack_ud(OP_SEND, idx));
    c->send_in_flight = true;
}

static void try_close_conn(
    struct io_uring *ring,
    struct io_uring_buf_ring *br,
    int *br_pending,
    conn_t *c,
    uint32_t idx
) {
    if (c->closed || c->closing || !c->eof) return;
    if (c->send_in_flight || c->q_head != c->q_tail) return;
    if (c->recv_active) return;

    struct io_uring_sqe *sqe = get_sqe_flush(ring, br, br_pending);
    if (!sqe) return;
    io_uring_prep_close(sqe, c->fd);
    io_uring_sqe_set_data64(sqe, pack_ud(OP_CLOSE, idx));
    c->closing = true;
}

static void start_recv(
    struct io_uring *ring,
    struct io_uring_buf_ring *br,
    int *br_pending,
    conn_t *c,
    uint32_t idx
) {
    if (c->closed || c->closing || c->recv_active || c->eof) return;
    struct io_uring_sqe *sqe = get_sqe_flush(ring, br, br_pending);
    if (!sqe) {
        c->recv_paused = true;
        return;
    }
    io_uring_prep_recv_multishot(sqe, c->fd, NULL, 0, 0);
    sqe->flags |= IOSQE_BUFFER_SELECT;
    sqe->buf_group = 0;
    io_uring_sqe_set_data64(sqe, pack_ud(OP_RECV, idx));
    c->recv_active = true;
    c->recv_paused = false;
}

static void start_accept(
    struct io_uring *ring,
    struct io_uring_buf_ring *br,
    int *br_pending,
    int listen_fd
) {
    struct io_uring_sqe *sqe = get_sqe_flush(ring, br, br_pending);
    if (!sqe) return;
    io_uring_prep_multishot_accept(sqe, listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    sqe->flags = 0;
    io_uring_sqe_set_data64(sqe, pack_ud(OP_ACCEPT, 0));
}

int main(int argc, char **argv) {
    uint16_t port = (argc >= 2) ? (uint16_t)atoi(argv[1]) : 7000;
    unsigned sq_entries = (argc >= 3) ? (unsigned)atoi(argv[2]) : 1024u;
    unsigned num_chunks = (argc >= 4) ? (unsigned)atoi(argv[3]) : 1024u;
    size_t chunk_size = 4096;

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    int listen_fd = create_listener("127.0.0.1", port, 1024);
    if (listen_fd < 0) {
        fprintf(stderr, "listen failed: %s\n", strerror(-listen_fd));
        return 1;
    }

    struct io_uring ring;
    struct io_uring_params params;
    memset(&params, 0, sizeof(params));
    params.flags = IORING_SETUP_CQSIZE | IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN;
    params.cq_entries = sq_entries * 4u;

    int rc = io_uring_queue_init_params(sq_entries, &ring, &params);
    if (rc < 0) {
        fprintf(stderr, "io_uring_queue_init_params failed: %s\n", strerror(-rc));
        close(listen_fd);
        return 1;
    }

    size_t br_bytes = (size_t)num_chunks * sizeof(struct io_uring_buf);
    if (br_bytes < 4096) br_bytes = 4096;
    struct io_uring_buf_ring *br = NULL;
    uint8_t *slab = NULL;
    if (posix_memalign((void **)&br, 4096, br_bytes) != 0 ||
        posix_memalign((void **)&slab, 4096, (size_t)num_chunks * chunk_size) != 0) {
        fprintf(stderr, "posix_memalign failed\n");
        return 1;
    }
    memset(br, 0, br_bytes);
    memset(slab, 0, (size_t)num_chunks * chunk_size);

    io_uring_buf_ring_init(br);
    int br_mask = (int)(num_chunks - 1u);
    for (unsigned bid = 0; bid < num_chunks; bid++) {
        io_uring_buf_ring_add(br, slab + (size_t)bid * chunk_size, (unsigned)chunk_size, (uint16_t)bid, br_mask, (int)bid);
    }
    io_uring_buf_ring_advance(br, (int)num_chunks);

    struct io_uring_buf_reg reg;
    memset(&reg, 0, sizeof(reg));
    reg.ring_addr = (uint64_t)(uintptr_t)br;
    reg.ring_entries = num_chunks;
    reg.bgid = 0;
    rc = io_uring_register_buf_ring(&ring, &reg, 0);
    if (rc < 0) {
        fprintf(stderr, "io_uring_register_buf_ring failed: %s\n", strerror(-rc));
        return 1;
    }

    int br_pending = 0;
    size_t conn_cap = 1024;
    size_t conn_count = 0;
    conn_t *conns = calloc(conn_cap, sizeof(conn_t));
    if (!conns) abort();

    start_accept(&ring, br, &br_pending, listen_fd);

    printf("c_echo_server listening on 127.0.0.1:%u (sq=%u cq=%u chunks=%u)\n",
           port, sq_entries, params.cq_entries, num_chunks);
    fflush(stdout);

    uint64_t total_accepted = 0;
    uint64_t total_bytes_echoed = 0;
    uint64_t total_closed = 0;
    struct io_uring_cqe *cqes[64];

    struct __kernel_timespec ts;
    ts.tv_sec = 0;
    ts.tv_nsec = 50000000LL; /* 50ms */

    while (!g_stop) {
        if (br_pending > 0) {
            io_uring_buf_ring_advance(br, br_pending);
            br_pending = 0;
        }

        struct io_uring_cqe *wait_cqe = NULL;
        int wrc = io_uring_submit_and_wait_timeout(&ring, &wait_cqe, 1, &ts, NULL);
        if (wrc < 0 && wrc != -ETIME && wrc != -EINTR) {
            fprintf(stderr, "io_uring_submit_and_wait_timeout: %d\n", wrc);
            break;
        }

        while (true) {
            unsigned n = io_uring_peek_batch_cqe(&ring, cqes, 64);
            if (n == 0) break;

            for (unsigned i = 0; i < n; i++) {
                struct io_uring_cqe *cqe = cqes[i];
                uint8_t op = ud_op(cqe->user_data);
                uint32_t idx = ud_idx(cqe->user_data);
                bool has_more = (cqe->flags & IORING_CQE_F_MORE) != 0;

                if (op == OP_ACCEPT) {
                    if (cqe->res >= 0) {
                        if (conn_count == conn_cap) {
                            size_t new_cap = conn_cap * 2;
                            conn_t *nc = realloc(conns, new_cap * sizeof(conn_t));
                            if (!nc) abort();
                            memset(nc + conn_cap, 0, (new_cap - conn_cap) * sizeof(conn_t));
                            conns = nc;
                            conn_cap = new_cap;
                        }
                        uint32_t cidx = (uint32_t)conn_count++;
                        conns[cidx].fd = cqe->res;
                        total_accepted++;
                        start_recv(&ring, br, &br_pending, &conns[cidx], cidx);
                    }
                    if (!has_more && !g_stop) {
                        start_accept(&ring, br, &br_pending, listen_fd);
                    }
                } else if (op == OP_RECV) {
                    conn_t *c = &conns[idx];
                    if ((cqe->flags & IORING_CQE_F_BUFFER) && cqe->res > 0) {
                        uint16_t bid = (uint16_t)(cqe->flags >> IORING_CQE_BUFFER_SHIFT);
                        conn_push_chunk(c, bid, (uint16_t)cqe->res);
                        try_start_send(&ring, br, &br_pending, slab, chunk_size, c, idx);
                    }
                    if (!has_more) {
                        c->recv_active = false;
                        if (cqe->res == -ENOBUFS) {
                            c->recv_paused = true;
                        } else {
                            c->eof = true;
                            try_close_conn(&ring, br, &br_pending, c, idx);
                        }
                    }
                } else if (op == OP_SEND) {
                    conn_t *c = &conns[idx];
                    c->send_in_flight = false;
                    pending_chunk_t *front = &c->queue[c->q_head % c->q_cap];
                    if (cqe->res > 0) {
                        total_bytes_echoed += (uint64_t)cqe->res;
                        if ((uint16_t)cqe->res < front->len) {
                            front->offset += (uint16_t)cqe->res;
                            front->len -= (uint16_t)cqe->res;
                        } else {
                            return_buf(br, slab, chunk_size, front->bid, br_mask, &br_pending);
                            c->q_head++;
                        }
                        try_start_send(&ring, br, &br_pending, slab, chunk_size, c, idx);
                        try_close_conn(&ring, br, &br_pending, c, idx);
                    } else {
                        /* error or 0 */
                        while (c->q_head != c->q_tail) {
                            pending_chunk_t *p = &c->queue[c->q_head % c->q_cap];
                            return_buf(br, slab, chunk_size, p->bid, br_mask, &br_pending);
                            c->q_head++;
                        }
                        c->eof = true;
                        try_close_conn(&ring, br, &br_pending, c, idx);
                    }
                } else if (op == OP_CLOSE) {
                    conn_t *c = &conns[idx];
                    c->closing = false;
                    c->closed = true;
                    free(c->queue);
                    c->queue = NULL;
                    total_closed++;
                }
            }
            io_uring_cq_advance(&ring, n);
        }

        /* Rearm any ENOBUFS-paused recvs after returning buffers */
        for (size_t i = 0; i < conn_count; i++) {
            if (conns[i].recv_paused && !conns[i].eof && !conns[i].closed) {
                start_recv(&ring, br, &br_pending, &conns[i], (uint32_t)i);
            }
        }
    }

    printf("c_echo_server shutdown accepted=%llu echoed_bytes=%llu closed=%llu\n",
           (unsigned long long)total_accepted,
           (unsigned long long)total_bytes_echoed,
           (unsigned long long)total_closed);

    io_uring_unregister_buf_ring(&ring, 0);
    io_uring_queue_exit(&ring);
    close(listen_fd);
    free(br);
    free(slab);
    for (size_t i = 0; i < conn_count; i++) {
        free(conns[i].queue);
    }
    free(conns);
    return 0;
}
