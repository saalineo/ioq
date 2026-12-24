#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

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

static void print_stats(const char *name, int batch, int ops, double samples[5]) {
    double sorted[5];
    memcpy(sorted, samples, sizeof(sorted));
    qsort(sorted, 5, sizeof(double), cmp_double);
    double median_ns = sorted[2];
    double min_ns = sorted[0];
    double max_ns = sorted[4];
    double mops = 1000.0 / median_ns;
    printf(
        "%-26s batch=%2d ops=%7d  median=%8.2f ns/op  (min=%8.2f max=%8.2f)  %7.3f Mops/s\n",
        name,
        batch,
        ops,
        median_ns,
        min_ns,
        max_ns,
        mops
    );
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
            unsigned n = io_uring_peek_batch_cqe(
                ring, cqes, (unsigned)(batch_size - done)
            );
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
            io_uring_prep_read_fixed(
                sqe, fd, buf + (size_t)i * 4096u, 4096u, 0ULL, 0
            );
            io_uring_sqe_set_data64(sqe, (uint64_t)i);
        }

        int sub = io_uring_submit(ring);
        if (sub != batch_size) {
            fprintf(stderr, "io_uring_submit failed: %d\n", sub);
            exit(1);
        }

        int done = 0;
        while (done < batch_size) {
            unsigned n = io_uring_peek_batch_cqe(
                ring, cqes, (unsigned)(batch_size - done)
            );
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
    const char *path = "/dev/shm/ioq_m0_c_4k.bin";
    uint8_t page[4096];
    for (int i = 0; i < 4096; ++i) {
        page[i] = (uint8_t)((i * 17 + 3) & 0xFF);
    }

    int wfd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (wfd < 0) {
        perror("open write");
        return 1;
    }
    if (write(wfd, page, sizeof(page)) != (ssize_t)sizeof(page)) {
        perror("write");
        close(wfd);
        unlink(path);
        return 1;
    }
    close(wfd);

    int rfd = open(path, O_RDONLY);
    if (rfd < 0) {
        perror("open read");
        unlink(path);
        return 1;
    }

    struct io_uring ring;
    struct io_uring_params params;
    memset(&params, 0, sizeof(params));
    params.flags =
        IORING_SETUP_CQSIZE | IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN;
    params.cq_entries = 512;

    int rc = io_uring_queue_init_params(256, &ring, &params);
    if (rc < 0) {
        fprintf(stderr, "io_uring_queue_init_params failed: %d\n", rc);
        close(rfd);
        unlink(path);
        return 1;
    }

    const size_t reg_size = 32u * 4096u;
    uint8_t *reg_buf = NULL;
    if (posix_memalign((void **)&reg_buf, 4096, reg_size) != 0 || !reg_buf) {
        fprintf(stderr, "posix_memalign failed\n");
        return 1;
    }
    memset(reg_buf, 0, reg_size);

    struct iovec iov = { .iov_base = reg_buf, .iov_len = reg_size };
    rc = io_uring_register_buffers(&ring, &iov, 1);
    if (rc < 0) {
        fprintf(stderr, "io_uring_register_buffers failed: %d\n", rc);
        return 1;
    }

    volatile uint64_t guard = 0;
    double samples[5];

    /* 1,000,000 batched no-ops (15,625 batches of 64 SQEs) */
    const int nop_batches = 15625;
    const int nop_batch = 64;
    const int nop_ops = nop_batches * nop_batch;
    guard ^= run_nop_batch(&ring, 500, nop_batch);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_nop_batch(&ring, nop_batches, nop_batch);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / (double)nop_ops;
    }
    print_stats("c_nop_batched", nop_batch, nop_ops, samples);

    /* 100,000 4 KB read_fixed calls on cached tmpfs (3,125 batches of 32 SQEs) */
    const int rf_batches = 3125;
    const int rf_batch = 32;
    const int rf_ops = rf_batches * rf_batch;
    guard ^= run_read_fixed_batch(&ring, rfd, reg_buf, 200, rf_batch);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_read_fixed_batch(&ring, rfd, reg_buf, rf_batches, rf_batch);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / (double)rf_ops;
    }
    print_stats("c_read_fixed_4k_batched", rf_batch, rf_ops, samples);

    /* 100,000 4 KB read_fixed calls single-op (100,000 batches of 1 SQE) */
    const int rf_single_ops = 100000;
    guard ^= run_read_fixed_batch(&ring, rfd, reg_buf, 2000, 1);
    for (int r = 0; r < 5; ++r) {
        uint64_t t0 = now_ns();
        guard ^= run_read_fixed_batch(&ring, rfd, reg_buf, rf_single_ops, 1);
        uint64_t t1 = now_ns();
        samples[r] = (double)(t1 - t0) / (double)rf_single_ops;
    }
    print_stats("c_read_fixed_4k_single", 1, rf_single_ops, samples);

    (void)guard;
    io_uring_unregister_buffers(&ring);
    free(reg_buf);
    io_uring_queue_exit(&ring);
    close(rfd);
    unlink(path);
    return 0;
}
