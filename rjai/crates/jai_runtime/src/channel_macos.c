// Darwin transport for local channels. Only processes with the same effective
// uid share the rendezvous directory. As with the writable ring itself, peers
// under that uid must trust one another not to race namespace operations.
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE 1
#endif
#include "channel.h"
#include <errno.h>
#include <fcntl.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#define CHANNEL_SEND_FLAGS 0
#define CHANNEL_RECV_FLAGS 0

typedef struct {
    int dir_fd;
    int lock_fd;
    int owns_lock;
    char path[sizeof(((struct sockaddr_un *)0)->sun_path)];
    size_t basename_offset;
    ino_t socket_inode;
    int recorded;
} ChannelEndpoint;

static int darwin_close_error(int fd) {
    int error = errno;
    close(fd);
    errno = error;
    return -1;
}

static int channel_received_fd(int fd) {
    return fcntl(fd, F_SETFD, FD_CLOEXEC);
}

static int darwin_socket(int fd) {
    if (fd < 0) return -1;
    int on = 1;
    if (channel_received_fd(fd) < 0 || fcntl(fd, F_SETFL, O_NONBLOCK) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof on) < 0)
        return darwin_close_error(fd);
    return fd;
}

static int channel_socket(void) {
    return darwin_socket(socket(AF_UNIX, SOCK_STREAM, 0));
}

static int channel_accept(int listener) {
    return darwin_socket(accept(listener, NULL, NULL));
}

static int channel_same_user(int fd) {
    uid_t uid;
    gid_t gid;
    if (getpeereid(fd, &uid, &gid) < 0) return 0;
    if (uid == geteuid()) return 1;
    errno = EACCES;
    return 0;
}

// Avoid TMPDIR: names must rendezvous across environments and fit sun_path.
// /private/tmp is Darwin's sticky system temp directory, not the /tmp symlink.
static int darwin_directory(char dir[64], int create) {
    snprintf(dir, 64, "/private/tmp/rjai-channel-%u", (unsigned)geteuid());
    if (create && mkdir(dir, 0700) < 0 && errno != EEXIST) return -1;
    int fd = open(dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    struct stat st;
    if (fstat(fd, &st) < 0) return darwin_close_error(fd);
    if (!S_ISDIR(st.st_mode) || st.st_uid != geteuid() || (st.st_mode & 0777) != 0700) {
        errno = EACCES;
        return darwin_close_error(fd);
    }
    return fd;
}

// Hex is injective even on a case-insensitive volume. The stable empty lock
// file's inode identifies this name within the directory without a hash or a
// sun_path length restriction. Never unlink the lock: contenders may already
// have opened it. flock is released even if the listener exits abnormally.
static int darwin_lock(ChannelEndpoint *endpoint, const char *dir, const uint8_t *name,
                       int64_t count, int listening) {
    static const char hex[] = "0123456789abcdef";
    char path[6 + 2 * 80] = "lock-";
    if (count < 1 || count > 80) {
        errno = EINVAL;
        return -1;
    }
    char *p = path + 5;
    for (int64_t i = 0; i < count; ++i) {
        *p++ = hex[name[i] >> 4];
        *p++ = hex[name[i] & 15];
    }
    *p = 0;
    int flags = O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
    int fd = openat(endpoint->dir_fd, path, flags | (listening ? O_RDWR | O_CREAT : O_RDONLY), 0600);
    if (fd < 0) return -1;
    struct stat st;
    if (fstat(fd, &st) < 0) return darwin_close_error(fd);
    if (!S_ISREG(st.st_mode) || st.st_uid != geteuid() || st.st_nlink != 1 ||
        (st.st_mode & 0777) != 0600 || st.st_size != 0) {
        errno = EACCES;
        return darwin_close_error(fd);
    }
    endpoint->basename_offset = strlen(dir) + 1;
    int n = snprintf(endpoint->path, sizeof endpoint->path, "%s/socket-%llu", dir,
                     (unsigned long long)st.st_ino);
    if (n < 0 || (size_t)n >= sizeof endpoint->path) {
        errno = ENAMETOOLONG;
        return darwin_close_error(fd);
    }
    if (!listening) return close(fd);
    if (flock(fd, LOCK_EX | LOCK_NB) < 0) return darwin_close_error(fd);
    endpoint->lock_fd = fd;
    endpoint->owns_lock = 1;
    return 0;
}

static const char *darwin_basename(const ChannelEndpoint *endpoint) {
    return endpoint->path + endpoint->basename_offset;
}

static int darwin_socket_stat(const ChannelEndpoint *endpoint, struct stat *st) {
    if (fstatat(endpoint->dir_fd, darwin_basename(endpoint), st, AT_SYMLINK_NOFOLLOW) < 0)
        return -1;
    if (!S_ISSOCK(st->st_mode) || st->st_uid != geteuid() || st->st_nlink != 1) {
        errno = EADDRINUSE;
        return -1;
    }
    return 0;
}

static int channel_endpoint(ChannelEndpoint *endpoint, const uint8_t *name, int64_t count,
                            int listening, struct sockaddr_un *addr, socklen_t *length) {
    char dir[64];
    endpoint->dir_fd = darwin_directory(dir, listening);
    if (endpoint->dir_fd < 0) return -1;
    if (darwin_lock(endpoint, dir, name, count, listening) < 0)
        return darwin_close_error(endpoint->dir_fd);
    memset(addr, 0, sizeof *addr);
    addr->sun_family = AF_UNIX;
    size_t size = strlen(endpoint->path) + 1;
    memcpy(addr->sun_path, endpoint->path, size);
    addr->sun_len = (uint8_t)(offsetof(struct sockaddr_un, sun_path) + size);
    *length = addr->sun_len;

    struct stat st;
    if (!listening) {
        if (darwin_socket_stat(endpoint, &st) < 0) return darwin_close_error(endpoint->dir_fd);
        return close(endpoint->dir_fd);
    }
    if (darwin_socket_stat(endpoint, &st) < 0) return errno == ENOENT ? 0 : -1;

    // Only the exclusive lock holder can recover a crashed listener. Refuse
    // even a socket in our reserved namespace if another service answers.
    int probe = channel_socket();
    if (probe < 0) return -1;
    if (connect(probe, (struct sockaddr *)addr, *length) == 0) errno = EADDRINUSE;
    if (errno != ECONNREFUSED) return darwin_close_error(probe);
    close(probe);
    struct stat current;
    if (darwin_socket_stat(endpoint, &current) < 0) return -1;
    if (st.st_ino != current.st_ino || st.st_dev != current.st_dev) {
        errno = EADDRINUSE;
        return -1;
    }
    return unlinkat(endpoint->dir_fd, darwin_basename(endpoint), 0);
}

#define CHANNEL_DID_BIND(endpoint) darwin_did_bind(endpoint)
static int darwin_did_bind(ChannelEndpoint *endpoint) {
    struct stat st;
    if (darwin_socket_stat(endpoint, &st) < 0) return -1;
    endpoint->socket_inode = st.st_ino;
    endpoint->recorded = 1;
    return 0;
}

static void channel_endpoint_close(ChannelEndpoint *endpoint, int bound) {
    if (!endpoint->owns_lock) return;
    int error = errno;
    struct stat st;
    if (bound && endpoint->recorded && darwin_socket_stat(endpoint, &st) == 0 &&
        st.st_ino == endpoint->socket_inode)
        unlinkat(endpoint->dir_fd, darwin_basename(endpoint), 0);
    close(endpoint->lock_fd);
    close(endpoint->dir_fd);
    errno = error;
}

static int channel_backing(int64_t extent) {
    char dir[64], path[32];
    int directory = darwin_directory(dir, 0);
    if (directory < 0) return -1;
    unsigned long long nonce;
    arc4random_buf(&nonce, sizeof nonce);
    snprintf(path, sizeof path, "ring-%016llx", nonce);
    int fd = openat(directory, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) return darwin_close_error(directory);
    if (unlinkat(directory, path, 0) < 0) {
        darwin_close_error(fd);
        return darwin_close_error(directory);
    }
    close(directory);
    if (ftruncate(fd, extent) < 0) return darwin_close_error(fd);
    return fd;
}

#include "channel_posix.h"
