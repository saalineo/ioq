#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv) {
    const char *host = (argc >= 2) ? argv[1] : "127.0.0.1";
    uint16_t port = (argc >= 3) ? (uint16_t)atoi(argv[2]) : 17300;
    int cycles = (argc >= 4) ? atoi(argv[3]) : 10000;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, host, &addr.sin_addr);

    uint8_t msg[64];
    uint8_t buf[64];
    memset(msg, 0x55, sizeof(msg));

    for (int i = 0; i < cycles; i++) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) { perror("socket"); return 1; }
        int opt = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));
        struct linger lg = { .l_onoff = 1, .l_linger = 0 };
        setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
        if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            perror("connect");
            close(fd);
            return 1;
        }
        size_t s = 0;
        while (s < sizeof(msg)) {
            ssize_t n = send(fd, msg + s, sizeof(msg) - s, MSG_NOSIGNAL);
            if (n <= 0) break;
            s += (size_t)n;
        }
        size_t r = 0;
        while (r < sizeof(buf)) {
            ssize_t n = recv(fd, buf + r, sizeof(buf) - r, 0);
            if (n <= 0) break;
            r += (size_t)n;
        }
        close(fd);
    }
    printf("churn_client completed %d cycles\n", cycles);
    return 0;
}
