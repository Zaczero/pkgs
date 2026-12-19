// Per-user abstract rendezvous and private, fixed-extent Linux backing store.
#define _GNU_SOURCE
#include "channel.h"
#include <errno.h>
#include <fcntl.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

typedef struct { int unused; } ChannelEndpoint;

static int channel_socket(void) {
    return socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
}

static int channel_accept(int listener) {
    return accept4(listener, NULL, NULL, SOCK_CLOEXEC | SOCK_NONBLOCK);
}

static int channel_endpoint(ChannelEndpoint *endpoint, const uint8_t *name, int64_t count,
                            int listening, struct sockaddr_un *addr, socklen_t *length) {
    (void)endpoint;
    (void)listening;
    addr->sun_family = AF_UNIX;
    addr->sun_path[0] = 0;
    memcpy(addr->sun_path + 1, name, count);
    size_t offset = 1 + count;
    size_t space = sizeof(addr->sun_path) - offset;
    int suffix = snprintf(addr->sun_path + offset, space, ".%u", (unsigned)geteuid());
    if (suffix < 0 || (size_t)suffix >= space) {
        errno = ENAMETOOLONG;
        return -1;
    }
    *length = offsetof(struct sockaddr_un, sun_path) + offset + suffix;
    return 0;
}

static void channel_endpoint_close(ChannelEndpoint *endpoint, int bound) {
    (void)endpoint;
    (void)bound;
}

static int channel_same_user(int fd) {
    struct ucred peer;
    socklen_t size = sizeof(peer);
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &size) < 0) return 0;
    if (size == sizeof(peer) && peer.uid == geteuid()) return 1;
    errno = EACCES;
    return 0;
}

static int channel_backing(int64_t extent) {
    int fd = memfd_create("jai-memory-visualization", MFD_CLOEXEC | MFD_ALLOW_SEALING);
    if (fd < 0) return -1;
    if (ftruncate(fd, extent) == 0 &&
        fcntl(fd, F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL) == 0) return fd;
    int error = errno;
    close(fd);
    errno = error;
    return -1;
}

static int channel_received_fd(int fd) {
    (void)fd; // MSG_CMSG_CLOEXEC installs received descriptors atomically.
    return 0;
}

#define CHANNEL_SEND_FLAGS MSG_NOSIGNAL
#define CHANNEL_RECV_FLAGS MSG_CMSG_CLOEXEC
#include "channel_posix.h"
