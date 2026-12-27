#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

typedef struct {
    int fd;
    size_t sent;
    size_t recvd;
    uint64_t req_start_ns;
    bool sending;
} client_conn_t;

typedef struct {
    const char *host;
    uint16_t port;
    int num_conns;
    size_t msg_size;
    uint64_t warmup_end_ns;
    uint64_t end_ns;
    uint64_t measured_reqs;
    uint64_t measured_bytes;
    uint64_t *latencies;
    size_t lat_count;
    size_t lat_cap;
    int err;
} worker_arg_t;

static int cmp_u64(const void *a, const void *b) {
    uint64_t va = *(const uint64_t *)a;
    uint64_t vb = *(const uint64_t *)b;
    return (va > vb) - (va < vb);
}

static int connect_nonblock(const char *ip, uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;

    int opt = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        close(fd);
        return -1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        if (errno != EINPROGRESS) {
            close(fd);
            return -1;
        }
    }
    return fd;
}

static void *worker_main(void *arg) {
    worker_arg_t *w = (worker_arg_t *)arg;
    size_t msg_size = w->msg_size;

    uint8_t *send_buf = malloc(msg_size);
    uint8_t *recv_buf = malloc(msg_size);
    if (!send_buf || !recv_buf) abort();
    for (size_t i = 0; i < msg_size; i++) {
        send_buf[i] = (uint8_t)('A' + (i % 26));
    }

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) {
        perror("epoll_create1");
        w->err = 1;
        return NULL;
    }

    client_conn_t *conns = calloc((size_t)w->num_conns, sizeof(client_conn_t));
    if (!conns) abort();

    for (int i = 0; i < w->num_conns; i++) {
        int fd = connect_nonblock(w->host, w->port);
        if (fd < 0) {
            perror("connect_nonblock");
            w->err = 1;
            return NULL;
        }
        conns[i].fd = fd;
        conns[i].sending = true;
        conns[i].req_start_ns = now_ns();

        struct epoll_event ev;
        ev.events = EPOLLIN | EPOLLOUT | EPOLLET;
        ev.data.u32 = (uint32_t)i;
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
            perror("epoll_ctl");
            w->err = 1;
            return NULL;
        }
    }

    bool measuring = (now_ns() >= w->warmup_end_ns);
    struct epoll_event events[256];

    while (true) {
        uint64_t t_now = now_ns();
        if (t_now >= w->end_ns) break;
        if (!measuring && t_now >= w->warmup_end_ns) {
            measuring = true;
        }

        int nfds = epoll_wait(epfd, events, 256, 10);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }

        uint64_t batch_now = now_ns();
        if (!measuring && batch_now >= w->warmup_end_ns) {
            measuring = true;
        }

        for (int e = 0; e < nfds; e++) {
            uint32_t idx = events[e].data.u32;
            client_conn_t *c = &conns[idx];
            uint32_t evs = events[e].events;

            if (evs & (EPOLLERR | EPOLLHUP)) {
                fprintf(stderr, "socket error/hup on conn %u\n", idx);
                w->err = 1;
                goto cleanup;
            }

            while (true) {
                if (c->sending) {
                    if (c->sent == 0) {
                        c->req_start_ns = now_ns();
                    }
                    ssize_t n = send(c->fd, send_buf + c->sent, msg_size - c->sent, MSG_NOSIGNAL);
                    if (n > 0) {
                        c->sent += (size_t)n;
                        if (c->sent == msg_size) {
                            c->sending = false;
                            c->recvd = 0;
                        } else {
                            continue;
                        }
                    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                        break;
                    } else {
                        perror("send");
                        w->err = 1;
                        goto cleanup;
                    }
                }

                if (!c->sending) {
                    ssize_t n = recv(c->fd, recv_buf + c->recvd, msg_size - c->recvd, 0);
                    if (n > 0) {
                        c->recvd += (size_t)n;
                        if (c->recvd == msg_size) {
                            uint64_t rtt = now_ns() - c->req_start_ns;
                            if (measuring && c->req_start_ns >= w->warmup_end_ns) {
                                w->measured_reqs++;
                                w->measured_bytes += msg_size;
                                if (w->lat_count < w->lat_cap) {
                                    w->latencies[w->lat_count++] = rtt;
                                }
                            }
                            c->sent = 0;
                            c->recvd = 0;
                            c->sending = true;
                            continue;
                        }
                    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                        break;
                    } else if (n == 0) {
                        fprintf(stderr, "unexpected EOF on conn %u\n", idx);
                        w->err = 1;
                        goto cleanup;
                    } else {
                        perror("recv");
                        w->err = 1;
                        goto cleanup;
                    }
                }
            }
        }
    }

cleanup:
    for (int i = 0; i < w->num_conns; i++) {
        close(conns[i].fd);
    }
    close(epfd);
    free(conns);
    free(send_buf);
    free(recv_buf);
    return NULL;
}

int main(int argc, char **argv) {
    const char *host = "127.0.0.1";
    uint16_t port = 7000;
    int num_conns = 64;
    int num_threads = 1;
    size_t msg_size = 64;
    double duration_s = 5.0;
    double warmup_s = 1.0;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
            host = argv[++i];
        } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
            port = (uint16_t)atoi(argv[++i]);
        } else if (strcmp(argv[i], "--conns") == 0 && i + 1 < argc) {
            num_conns = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--threads") == 0 && i + 1 < argc) {
            num_threads = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--size") == 0 && i + 1 < argc) {
            msg_size = (size_t)atol(argv[++i]);
        } else if (strcmp(argv[i], "--duration") == 0 && i + 1 < argc) {
            duration_s = atof(argv[++i]);
        } else if (strcmp(argv[i], "--warmup") == 0 && i + 1 < argc) {
            warmup_s = atof(argv[++i]);
        }
    }

    if (num_threads < 1) num_threads = 1;
    if (num_threads > num_conns) num_threads = num_conns;

    uint64_t start_ns = now_ns();
    uint64_t warmup_end_ns = start_ns + (uint64_t)(warmup_s * 1e9);
    uint64_t end_ns = warmup_end_ns + (uint64_t)(duration_s * 1e9);

    size_t total_lat_cap = 8000000;
    size_t per_worker_cap = total_lat_cap / (size_t)num_threads;

    worker_arg_t *workers = calloc((size_t)num_threads, sizeof(worker_arg_t));
    pthread_t *tids = calloc((size_t)num_threads, sizeof(pthread_t));
    if (!workers || !tids) abort();

    int base_conns = num_conns / num_threads;
    int rem_conns = num_conns % num_threads;

    struct rusage ru_start;
    getrusage(RUSAGE_SELF, &ru_start);

    for (int t = 0; t < num_threads; t++) {
        workers[t].host = host;
        workers[t].port = port;
        workers[t].num_conns = base_conns + (t < rem_conns ? 1 : 0);
        workers[t].msg_size = msg_size;
        workers[t].warmup_end_ns = warmup_end_ns;
        workers[t].end_ns = end_ns;
        workers[t].lat_cap = per_worker_cap;
        workers[t].latencies = malloc(per_worker_cap * sizeof(uint64_t));
        if (!workers[t].latencies) abort();
        pthread_create(&tids[t], NULL, worker_main, &workers[t]);
    }

    uint64_t total_reqs = 0;
    uint64_t total_bytes = 0;
    size_t total_lats = 0;
    int any_err = 0;

    for (int t = 0; t < num_threads; t++) {
        pthread_join(tids[t], NULL);
        total_reqs += workers[t].measured_reqs;
        total_bytes += workers[t].measured_bytes;
        total_lats += workers[t].lat_count;
        if (workers[t].err) any_err = 1;
    }

    struct rusage ru_end;
    getrusage(RUSAGE_SELF, &ru_end);

    if (any_err) return 1;

    uint64_t actual_end_ns = now_ns();
    double elapsed_s = (double)(actual_end_ns - warmup_end_ns) / 1e9;
    double wall_total_s = (double)(actual_end_ns - start_ns) / 1e9;
    double cli_usr_s = (double)(ru_end.ru_utime.tv_sec - ru_start.ru_utime.tv_sec)
                     + (double)(ru_end.ru_utime.tv_usec - ru_start.ru_utime.tv_usec) / 1e6;
    double cli_sys_s = (double)(ru_end.ru_stime.tv_sec - ru_start.ru_stime.tv_sec)
                     + (double)(ru_end.ru_stime.tv_usec - ru_start.ru_stime.tv_usec) / 1e6;
    double cli_cpu_pct = 100.0 * (cli_usr_s + cli_sys_s) / wall_total_s;

    double req_per_s = (double)total_reqs / elapsed_s;
    double mb_per_s = ((double)total_bytes / (1024.0 * 1024.0)) / elapsed_s;

    uint64_t *all_lats = malloc(total_lats * sizeof(uint64_t));
    if (!all_lats && total_lats > 0) abort();
    size_t off = 0;
    for (int t = 0; t < num_threads; t++) {
        if (workers[t].lat_count > 0) {
            memcpy(all_lats + off, workers[t].latencies, workers[t].lat_count * sizeof(uint64_t));
            off += workers[t].lat_count;
        }
        free(workers[t].latencies);
    }

    double p50 = 0, p99 = 0, p999 = 0;
    if (total_lats > 0) {
        qsort(all_lats, total_lats, sizeof(uint64_t), cmp_u64);
        p50 = (double)all_lats[(size_t)((total_lats - 1) * 0.50)] / 1000.0;
        p99 = (double)all_lats[(size_t)((total_lats - 1) * 0.99)] / 1000.0;
        p999 = (double)all_lats[(size_t)((total_lats - 1) * 0.999)] / 1000.0;
    }

    printf("conns=%d thr_n=%d size=%zu reqs=%llu elapsed=%.3fs thr=%.1f req/s bw=%.2f MB/s p50=%.2f us p99=%.2f us p99.9=%.2f us cli_cpu=%.1f%% (usr=%.2fs sys=%.2fs)\n",
           num_conns, num_threads, msg_size, (unsigned long long)total_reqs, elapsed_s,
           req_per_s, mb_per_s, p50, p99, p999, cli_cpu_pct, cli_usr_s, cli_sys_s);

    free(all_lats);
    free(workers);
    free(tids);
    return 0;
}
