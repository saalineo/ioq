#define _POSIX_C_SOURCE 200809L

#include <fcntl.h>
#include <liburing.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "../c/ioq_uring_shim.h"

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static int cmp_double(const void *a, const void *b) {
    double da = *(const double *)a;
    double db = *(const double *)b;
    return (da > db) - (da < db);
}

static void print_stats(const char *name, int batch, int ops, double samples_ns_per_op[5]) {
    double sorted[5];
    memcpy(sorted, samples_ns_per_op, sizeof(sorted));
    qsort(sorted, 5, sizeof(double), cmp_double);
    double median_ns = sorted[2];
    double min_ns = sorted[0];
    double max_ns = sorted[4];
    double mops = 1000.0 / median_ns;
    printf("%-24s batch=%2d ops=%7d  median=%8.2f ns/op  (min=%8.2f max=%8.2f)  %7.3f Mops/s\n",
           name, batch, ops, median_ns, min_ns, max_ns, mops);
}

static uint64_t run_nop_batch(struct io_uring *ring, int batches, int batch_size) {
    uint64_t sink = 0;
    struct io_uring_cqe *cqes[64];

    for (int b = 0; b < batches; ++b) {
        for (int i = 0; i < batch_size; ++i) {
            struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
            if (!sqe) {
                fprintf(stderr, "SQ full in nop benchmark\n");
                exit(1);
            }
            io_uring_prep_nop(sqe);
            io_uring_sqe_set_data64(sqe, (uint64_t)(b * batch_size + i));
        }

        int sub = io_uring_submit(ring);
        if (sub != batch_size) {
            fprintf(stderr, "io_uring_submit failed: %d\n", sub);
            exit(1);
        }

        int done = 0;
        while (done < batch_size) {
            unsigned n = io_uring_peek_batch_cqe(ring, cqes, (unsigned)(batch_size - done));
            if (n == 0) {
                struct io_uring_cqe *cqe = NULL;
                int wrc = io_uring_wait_cqe(ring, &cqe);
                if (wrc < 0) {
                    fprintf(stderr, "io_uring_wait_cqe failed: %d\n", wrc);
                    exit(1);
                }
                continue;
            }
            for (unsigned j = 0; j < n; ++j) {
                sink ^= io_uring_cqe_get_data64(cqes[j]);
                if (cqes[j]->res < 0) {
                    fprintf(stderr, "nop CQE failed: %d\n", cqes[j]->res);
                    exit(1);
                }
            }
            io_uring_cq_advance(ring, n);
            done += (int)n;
        }
    }
    return sink;
}

static uint64_t run_read_fixed_batch(
    struct io_uring *ring,
    int fd,
    uint8_t *buf,
    int batches,
    int batch_size
) {
    uint64_t sink = 0;
    struct io_uring_cqe *cqes[64];

    for (int b = 0; b < batches; ++b) {
        for (int i = 0; i < batch_size; ++i) {
            struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
            if (!sqe) {
                fprintf(stderr, "SQ full in read_fixed benchmark\n");
                exit(1);
            }
            io_uring_prep_read_fixed(sqe, fd, buf + (size_t)i * 4096u, 4096u, 0ULL, 0);
            io_uring_sqe_set_data64(sqe, (uint64_t)i);
        }

        int sub = io_uring_submit(ring);
        if (sub != batch_size) {
            fprintf(stderr, "io_uring_submit failed: %d\n", sub);
            exit(1);
        }

        int done = 0;
        while (done < batch_size) {
            unsigned n = io_uring_peek_batch_cqe(ring, cqes, (unsigned)(batch_size - done));
            if (n == 0) {
                struct io_uring_cqe *cqe = NULL;
                int wrc = io_uring_wait_cqe(ring, &cqe);
                if (wrc < 0) {
                    fprintf(stderr, "io_uring_wait_cqe failed: %d\n", wrc);
                    exit(1);
                }
                continue;
            }
            for (unsigned j = 0; j < n; ++j) {
                if (cqes[j]->res != 4096) {
                    fprintf(stderr, "read_fixed CQE res=%d\n", cqes[j]->res);
                    exit(1);
                }
                sink += buf[(size_t)io_uring_cqe_get_data64(cqes[j]) * 4096u];
            }
            io_uring_cq_advance(ring, n);
            done += (int)n;
        }
    }
    return sink;
}

int main(void) {
    const char *path = "/tmp/ioq_bench_c_4k.bin";
    uint8_t page[4096];
    for (int i = 0; i < 4096; ++i) {
        page[i] = (uint8_t)((i * 17 + 3) & 0xFF);
    }

    int wfd = ioq_open_rw_create_trunc(path, 0644);
    if (wfd < 0 || ioq_write_fd(wfd, page, sizeof(page)) != (ssize_t)sizeof(page)) {
        fprintf(stderr, "failed to create bench file\n");
        return 1;
    }
    ioq_close_fd(wfd);

    int rfd = ioq_open_rdonly(path);
    if (rfd < 0) {
        fprintf(stderr, "failed to open bench file\n");
        return 1;
    }

    struct io_uring *ring = (struct io_uring *)ioq_ring_alloc();
    if (!ring) {
        fprintf(stderr, "ioq_ring_alloc failed\n");
        return 1;
    }
    int rc = ioq_ring_init(ring, 256, 0, 512);
    if (rc < 0) {
        fprintf(stderr, "ioq_ring_init failed: %d\n", rc);
        ioq_ring_free(ring);
        return 1;
    }

    const size_t reg_size = 32u * 4096u;
    uint8_t *reg_buf = (uint8_t *)ioq_alloc_aligned(4096, reg_size);
    if (!reg_buf) {
        fprintf(stderr, "ioq_alloc_aligned failed\n");
        return 1;
    }
    struct iovec iov = { .iov_base = reg_buf, .iov_len = reg_size };
    rc = io_uring_register_buffers(ring, &iov, 1);
    if (rc < 0) {
        fprintf(stderr, "io_uring_register_buffers failed: %d\n", rc);
        return 1;
    }

    volatile uint64_t guard = 0;
    double samples[5];

    /* NOP batch=1 */
    guard ^= run_nop_batch(ring, 5000, 1);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_nop_batch(ring, 50000, 1);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / 50000.0;
    }
    print_stats("c_nop_single", 1, 50000, samples);

    /* NOP batch=64 */
    guard ^= run_nop_batch(ring, 500, 64);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_nop_batch(ring, 5000, 64);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / (5000.0 * 64.0);
    }
    print_stats("c_nop_batched", 64, 5000 * 64, samples);

    /* READ_FIXED 4KB batch=1 */
    guard ^= run_read_fixed_batch(ring, rfd, reg_buf, 2000, 1);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_read_fixed_batch(ring, rfd, reg_buf, 20000, 1);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / 20000.0;
    }
    print_stats("c_read_fixed_4k_single", 1, 20000, samples);

    /* READ_FIXED 4KB batch=32 */
    guard ^= run_read_fixed_batch(ring, rfd, reg_buf, 500, 32);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_read_fixed_batch(ring, rfd, reg_buf, 5000, 32);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / (5000.0 * 32.0);
    }
    print_stats("c_read_fixed_4k_batched", 32, 5000 * 32, samples);

    (void)guard;
    io_uring_unregister_buffers(ring);
    ioq_free_aligned(reg_buf);
    io_uring_queue_exit(ring);
    ioq_ring_free(ring);
    ioq_close_fd(rfd);
    ioq_unlink_path(path);
    return 0;
}
