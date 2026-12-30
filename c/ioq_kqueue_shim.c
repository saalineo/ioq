#define _POSIX_C_SOURCE 200809L

#include "ioq_kqueue_shim.h"

#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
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
