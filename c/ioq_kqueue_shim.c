#define _POSIX_C_SOURCE 200809L

#include "ioq_kqueue_shim.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#include <sys/event.h>
#include <time.h>
#define IOQ_HAS_KQUEUE 1
#else
#define IOQ_HAS_KQUEUE 0
#endif

int ioq_kq_is_supported(void) {
    return IOQ_HAS_KQUEUE;
}

int ioq_fd_set_nonblock(int fd) {
    if (fd < 0) {
        return -EBADF;
    }
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -errno;
    }
    if ((flags & O_NONBLOCK) == 0) {
        if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
            return -errno;
        }
    }
    int fdflags = fcntl(fd, F_GETFD, 0);
    if (fdflags >= 0 && (fdflags & FD_CLOEXEC) == 0) {
        (void)fcntl(fd, F_SETFD, fdflags | FD_CLOEXEC);
    }
    return 0;
}

#if IOQ_HAS_KQUEUE

static int16_t to_native_filter(int32_t filter) {
    if (filter == IOQ_KQ_FILTER_READ) return EVFILT_READ;
    if (filter == IOQ_KQ_FILTER_WRITE) return EVFILT_WRITE;
    if (filter == IOQ_KQ_FILTER_USER) return EVFILT_USER;
    return (int16_t)filter;
}

static int32_t from_native_filter(int16_t filter) {
    if (filter == EVFILT_READ) return IOQ_KQ_FILTER_READ;
    if (filter == EVFILT_WRITE) return IOQ_KQ_FILTER_WRITE;
    if (filter == EVFILT_USER) return IOQ_KQ_FILTER_USER;
    return (int32_t)filter;
}

int ioq_kq_create(void) {
    int kq = kqueue();
    if (kq < 0) {
        return -errno;
    }
    int fdflags = fcntl(kq, F_GETFD, 0);
    if (fdflags >= 0) {
        (void)fcntl(kq, F_SETFD, fdflags | FD_CLOEXEC);
    }
    return kq;
}

int ioq_kq_close(int kq) {
    if (kq < 0) {
        return 0;
    }
    return close(kq) < 0 ? -errno : 0;
}

int ioq_kq_register_read(int kq, int fd, uint64_t udata, int oneshot) {
    struct kevent kev;
    uint16_t flags = EV_ADD | EV_ENABLE | (oneshot ? EV_ONESHOT : EV_CLEAR);
    EV_SET(&kev, (uintptr_t)fd, EVFILT_READ, flags, 0, 0, (void *)(uintptr_t)udata);
    return kevent(kq, &kev, 1, NULL, 0, NULL) < 0 ? -errno : 0;
}

int ioq_kq_register_write(int kq, int fd, uint64_t udata, int oneshot) {
    struct kevent kev;
    uint16_t flags = EV_ADD | EV_ENABLE | (oneshot ? EV_ONESHOT : EV_CLEAR);
    EV_SET(&kev, (uintptr_t)fd, EVFILT_WRITE, flags, 0, 0, (void *)(uintptr_t)udata);
    return kevent(kq, &kev, 1, NULL, 0, NULL) < 0 ? -errno : 0;
}

int ioq_kq_delete_filter(int kq, int fd, int32_t filter) {
    struct kevent kev;
    EV_SET(&kev, (uintptr_t)fd, to_native_filter(filter), EV_DELETE, 0, 0, NULL);
    if (kevent(kq, &kev, 1, NULL, 0, NULL) < 0) {
        if (errno == ENOENT || errno == EBADF) {
            return 0;
        }
        return -errno;
    }
    return 0;
}

int ioq_kq_register_user_wakeup(int kq, uint64_t ident) {
    struct kevent kev;
    EV_SET(&kev, (uintptr_t)ident, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0, NULL);
    return kevent(kq, &kev, 1, NULL, 0, NULL) < 0 ? -errno : 0;
}

int ioq_kq_trigger_user_wakeup(int kq, uint64_t ident) {
    struct kevent kev;
    EV_SET(&kev, (uintptr_t)ident, EVFILT_USER, 0, NOTE_TRIGGER, 0, NULL);
    return kevent(kq, &kev, 1, NULL, 0, NULL) < 0 ? -errno : 0;
}

int ioq_kq_wait(
    int kq,
    struct ioq_kq_event *out_events,
    int max_events,
    uint64_t timeout_ns
) {
    if (max_events <= 0 || !out_events) {
        return 0;
    }
    if (max_events > 256) {
        max_events = 256;
    }
    struct kevent native[256];
    struct timespec ts;
    struct timespec *tsp = NULL;
    if (timeout_ns != UINT64_MAX) {
        ts.tv_sec = (time_t)(timeout_ns / 1000000000ULL);
        ts.tv_nsec = (long)(timeout_ns % 1000000000ULL);
        tsp = &ts;
    }

    int n = kevent(kq, NULL, 0, native, max_events, tsp);
    if (n < 0) {
        if (errno == EINTR) {
            return 0;
        }
        return -errno;
    }

    for (int i = 0; i < n; i++) {
        out_events[i].ident = (uint64_t)native[i].ident;
        out_events[i].udata = (uint64_t)(uintptr_t)native[i].udata;
        out_events[i].data = (int64_t)native[i].data;
        out_events[i].filter = from_native_filter(native[i].filter);
        out_events[i].flags = 0;
        if (native[i].flags & EV_EOF) {
            out_events[i].flags |= IOQ_KQ_FLAG_EOF;
        }
        if (native[i].flags & EV_ERROR) {
            out_events[i].flags |= IOQ_KQ_FLAG_ERROR;
            out_events[i].err = (int32_t)native[i].data;
        } else {
            out_events[i].err = 0;
        }
        out_events[i].fflags = (uint32_t)native[i].fflags;
    }
    return n;
}

#else /* !IOQ_HAS_KQUEUE (Linux stub so shared build succeeds) */

int ioq_kq_create(void) {
    return -ENOSYS;
}

int ioq_kq_close(int kq) {
    (void)kq;
    return 0;
}

int ioq_kq_register_read(int kq, int fd, uint64_t udata, int oneshot) {
    (void)kq; (void)fd; (void)udata; (void)oneshot;
    return -ENOSYS;
}

int ioq_kq_register_write(int kq, int fd, uint64_t udata, int oneshot) {
    (void)kq; (void)fd; (void)udata; (void)oneshot;
    return -ENOSYS;
}

int ioq_kq_delete_filter(int kq, int fd, int32_t filter) {
    (void)kq; (void)fd; (void)filter;
    return -ENOSYS;
}

int ioq_kq_register_user_wakeup(int kq, uint64_t ident) {
    (void)kq; (void)ident;
    return -ENOSYS;
}

int ioq_kq_trigger_user_wakeup(int kq, uint64_t ident) {
    (void)kq; (void)ident;
    return -ENOSYS;
}

int ioq_kq_wait(
    int kq,
    struct ioq_kq_event *out_events,
    int max_events,
    uint64_t timeout_ns
) {
    (void)kq; (void)out_events; (void)max_events; (void)timeout_ns;
    return -ENOSYS;
}

#endif /* IOQ_HAS_KQUEUE */

int ioq_kq_accept(int listener_fd) {
    int cfd = accept(listener_fd, NULL, NULL);
    if (cfd < 0) {
        return -errno;
    }
    int rc = ioq_fd_set_nonblock(cfd);
    if (rc < 0) {
        close(cfd);
        return rc;
    }
#ifdef SO_NOSIGPIPE
    int opt = 1;
    (void)setsockopt(cfd, SOL_SOCKET, SO_NOSIGPIPE, &opt, sizeof(opt));
#endif
    return cfd;
}

ssize_t ioq_kq_recv(int fd, void *buf, size_t len) {
    ssize_t n = recv(fd, buf, len, 0);
    return n < 0 ? (ssize_t)(-errno) : n;
}

ssize_t ioq_kq_send(int fd, const void *buf, size_t len) {
#ifdef MSG_NOSIGNAL
    ssize_t n = send(fd, buf, len, MSG_NOSIGNAL);
#else
    ssize_t n = send(fd, buf, len, 0);
#endif
    return n < 0 ? (ssize_t)(-errno) : n;
}

ssize_t ioq_kq_pread(int fd, void *buf, size_t len, uint64_t offset) {
    ssize_t n = pread(fd, buf, len, (off_t)offset);
    return n < 0 ? (ssize_t)(-errno) : n;
}

ssize_t ioq_kq_pwrite(int fd, const void *buf, size_t len, uint64_t offset) {
    ssize_t n = pwrite(fd, buf, len, (off_t)offset);
    return n < 0 ? (ssize_t)(-errno) : n;
}

int ioq_kq_fsync(int fd, int datasync) {
#if defined(__APPLE__)
    if (!datasync) {
        if (fcntl(fd, F_FULLFSYNC) == 0) {
            return 0;
        }
        return fsync(fd) < 0 ? -errno : 0;
    }
    return fsync(fd) < 0 ? -errno : 0;
#else
    if (datasync) {
        return fdatasync(fd) < 0 ? -errno : 0;
    }
    return fsync(fd) < 0 ? -errno : 0;
#endif
}

struct ioq_kq_file_job {
    uint64_t token;
    int op_kind;
    int fd;
    void *buf;
    size_t length;
    uint64_t offset;
    int datasync;
};

struct ioq_kq_file_pool {
    int kq_fd;
    uint64_t wake_ident;
    int num_threads;
    pthread_t *threads;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_cond_t drain_cv;

    struct ioq_kq_file_job *jobs;
    int q_cap;
    int q_head;
    int q_tail;
    int q_count;

    struct ioq_kq_file_cqe *cqes;
    int c_cap;
    int c_count;

    int active_workers;
    int shutting_down;
};

static void pool_push_cqe_locked(
    struct ioq_kq_file_pool *p,
    uint64_t token,
    int64_t res,
    int32_t err
) {
    if (p->c_count >= p->c_cap) {
        int new_cap = p->c_cap > 0 ? p->c_cap * 2 : 64;
        struct ioq_kq_file_cqe *grown = (struct ioq_kq_file_cqe *)realloc(
            p->cqes, (size_t)new_cap * sizeof(struct ioq_kq_file_cqe)
        );
        if (!grown) {
            return;
        }
        p->cqes = grown;
        p->c_cap = new_cap;
    }
    p->cqes[p->c_count].token = token;
    p->cqes[p->c_count].res = res;
    p->cqes[p->c_count].err = err;
    p->cqes[p->c_count]._pad = 0;
    p->c_count++;
}

static void *ioq_kq_file_worker(void *arg) {
    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)arg;
    for (;;) {
        pthread_mutex_lock(&p->mu);
        while (p->q_count == 0 && !p->shutting_down) {
            pthread_cond_wait(&p->cv, &p->mu);
        }
        if (p->q_count == 0 && p->shutting_down) {
            pthread_mutex_unlock(&p->mu);
            break;
        }

        struct ioq_kq_file_job job = p->jobs[p->q_head];
        p->q_head = (p->q_head + 1) % p->q_cap;
        p->q_count--;
        p->active_workers++;
        pthread_mutex_unlock(&p->mu);

        int64_t res = 0;
        int32_t err = 0;
        if (job.op_kind == IOQ_KQ_FILE_READ) {
            ssize_t n = ioq_kq_pread(job.fd, job.buf, job.length, job.offset);
            if (n < 0) {
                res = -1;
                err = (int32_t)(-n);
            } else {
                res = (int64_t)n;
            }
        } else if (job.op_kind == IOQ_KQ_FILE_WRITE) {
            ssize_t n = ioq_kq_pwrite(job.fd, job.buf, job.length, job.offset);
            if (n < 0) {
                res = -1;
                err = (int32_t)(-n);
            } else {
                res = (int64_t)n;
            }
        } else if (job.op_kind == IOQ_KQ_FILE_SYNC) {
            int rc = ioq_kq_fsync(job.fd, job.datasync);
            if (rc < 0) {
                res = -1;
                err = (int32_t)(-rc);
            } else {
                res = 0;
            }
        } else {
            res = -1;
            err = EINVAL;
        }

        pthread_mutex_lock(&p->mu);
        pool_push_cqe_locked(p, job.token, res, err);
        p->active_workers--;
        if (p->active_workers == 0 && p->q_count == 0) {
            pthread_cond_broadcast(&p->drain_cv);
        }
        pthread_mutex_unlock(&p->mu);

        if (p->kq_fd >= 0) {
            (void)ioq_kq_trigger_user_wakeup(p->kq_fd, p->wake_ident);
        }
    }
    return NULL;
}

void *ioq_kq_file_pool_create(
    int kq_fd,
    uint64_t wake_ident,
    int num_threads,
    int queue_cap
) {
    if (num_threads <= 0) num_threads = 4;
    if (num_threads > 16) num_threads = 16;
    if (queue_cap <= 0) queue_cap = 256;

    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)calloc(
        1, sizeof(struct ioq_kq_file_pool)
    );
    if (!p) return NULL;

    p->kq_fd = kq_fd;
    p->wake_ident = wake_ident;
    p->num_threads = num_threads;
    p->q_cap = queue_cap;
    p->c_cap = queue_cap;

    p->threads = (pthread_t *)calloc((size_t)num_threads, sizeof(pthread_t));
    p->jobs = (struct ioq_kq_file_job *)calloc(
        (size_t)queue_cap, sizeof(struct ioq_kq_file_job)
    );
    p->cqes = (struct ioq_kq_file_cqe *)calloc(
        (size_t)p->c_cap, sizeof(struct ioq_kq_file_cqe)
    );
    if (!p->threads || !p->jobs || !p->cqes) {
        free(p->threads);
        free(p->jobs);
        free(p->cqes);
        free(p);
        return NULL;
    }

    pthread_mutex_init(&p->mu, NULL);
    pthread_cond_init(&p->cv, NULL);
    pthread_cond_init(&p->drain_cv, NULL);

    int spawned = 0;
    for (int i = 0; i < num_threads; i++) {
        if (pthread_create(&p->threads[i], NULL, ioq_kq_file_worker, p) != 0) {
            break;
        }
        spawned++;
    }
    if (spawned == 0) {
        pthread_mutex_destroy(&p->mu);
        pthread_cond_destroy(&p->cv);
        pthread_cond_destroy(&p->drain_cv);
        free(p->threads);
        free(p->jobs);
        free(p->cqes);
        free(p);
        return NULL;
    }
    p->num_threads = spawned;
    return p;
}

void ioq_kq_file_pool_destroy(void *pool) {
    if (!pool) return;
    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)pool;

    pthread_mutex_lock(&p->mu);
    p->shutting_down = 1;
    pthread_cond_broadcast(&p->cv);
    pthread_mutex_unlock(&p->mu);

    for (int i = 0; i < p->num_threads; i++) {
        pthread_join(p->threads[i], NULL);
    }

    pthread_mutex_destroy(&p->mu);
    pthread_cond_destroy(&p->cv);
    pthread_cond_destroy(&p->drain_cv);
    free(p->threads);
    free(p->jobs);
    free(p->cqes);
    free(p);
}

int ioq_kq_file_pool_submit(
    void *pool,
    uint64_t token,
    int op_kind,
    int fd,
    void *buf,
    size_t length,
    uint64_t offset,
    int datasync
) {
    if (!pool) return -EINVAL;
    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)pool;

    pthread_mutex_lock(&p->mu);
    if (p->shutting_down) {
        pthread_mutex_unlock(&p->mu);
        return -ECANCELED;
    }
    if (p->q_count >= p->q_cap) {
        pthread_mutex_unlock(&p->mu);
        return -EAGAIN;
    }

    struct ioq_kq_file_job *j = &p->jobs[p->q_tail];
    j->token = token;
    j->op_kind = op_kind;
    j->fd = fd;
    j->buf = buf;
    j->length = length;
    j->offset = offset;
    j->datasync = datasync;

    p->q_tail = (p->q_tail + 1) % p->q_cap;
    p->q_count++;
    pthread_cond_signal(&p->cv);
    pthread_mutex_unlock(&p->mu);
    return 0;
}

int ioq_kq_file_pool_drain_cqes(
    void *pool,
    struct ioq_kq_file_cqe *out_cqes,
    int max_cqes
) {
    if (!pool || !out_cqes || max_cqes <= 0) return 0;
    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)pool;

    pthread_mutex_lock(&p->mu);
    int n = p->c_count < max_cqes ? p->c_count : max_cqes;
    if (n > 0) {
        memcpy(out_cqes, p->cqes, (size_t)n * sizeof(struct ioq_kq_file_cqe));
        int rem = p->c_count - n;
        if (rem > 0) {
            memmove(
                p->cqes,
                p->cqes + n,
                (size_t)rem * sizeof(struct ioq_kq_file_cqe)
            );
        }
        p->c_count = rem;
    }
    pthread_mutex_unlock(&p->mu);
    return n;
}

int ioq_kq_file_pool_cancel_queued(void *pool, uint64_t token) {
    if (!pool) return 0;
    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)pool;

    int cancelled = 0;
    pthread_mutex_lock(&p->mu);
    for (int i = 0; i < p->q_count; i++) {
        int idx = (p->q_head + i) % p->q_cap;
        if (p->jobs[idx].token == token) {
            for (int k = i; k < p->q_count - 1; k++) {
                int cur = (p->q_head + k) % p->q_cap;
                int nxt = (p->q_head + k + 1) % p->q_cap;
                p->jobs[cur] = p->jobs[nxt];
            }
            p->q_count--;
            p->q_tail = (p->q_head + p->q_count) % p->q_cap;
            pool_push_cqe_locked(p, token, -1, ECANCELED);
            if (p->active_workers == 0 && p->q_count == 0) {
                pthread_cond_broadcast(&p->drain_cv);
            }
            cancelled = 1;
            break;
        }
    }
    pthread_mutex_unlock(&p->mu);

    if (cancelled && p->kq_fd >= 0) {
        (void)ioq_kq_trigger_user_wakeup(p->kq_fd, p->wake_ident);
    }
    return cancelled;
}

int ioq_kq_file_pool_cancel_all_and_drain(void *pool, uint64_t timeout_ns) {
    if (!pool) return 1;
    struct ioq_kq_file_pool *p = (struct ioq_kq_file_pool *)pool;

    pthread_mutex_lock(&p->mu);
    int cancelled_any = p->q_count > 0;
    while (p->q_count > 0) {
        struct ioq_kq_file_job job = p->jobs[p->q_head];
        p->q_head = (p->q_head + 1) % p->q_cap;
        p->q_count--;
        pool_push_cqe_locked(p, job.token, -1, ECANCELED);
    }

    if (timeout_ns > 0 && p->active_workers > 0) {
        struct timespec dl;
        clock_gettime(CLOCK_REALTIME, &dl);
        uint64_t add_sec = timeout_ns / 1000000000ULL;
        uint64_t add_nsec = timeout_ns % 1000000000ULL;
        dl.tv_sec += (time_t)add_sec;
        dl.tv_nsec += (long)add_nsec;
        if (dl.tv_nsec >= 1000000000L) {
            dl.tv_sec += 1;
            dl.tv_nsec -= 1000000000L;
        }
        while (p->active_workers > 0) {
            int rc = pthread_cond_timedwait(&p->drain_cv, &p->mu, &dl);
            if (rc == ETIMEDOUT) {
                break;
            }
        }
    }
    int drained = (p->active_workers == 0) ? 1 : 0;
    pthread_mutex_unlock(&p->mu);

    if (cancelled_any && p->kq_fd >= 0) {
        (void)ioq_kq_trigger_user_wakeup(p->kq_fd, p->wake_ident);
    }
    return drained;
}
