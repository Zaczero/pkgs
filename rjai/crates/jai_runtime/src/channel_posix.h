// AF_UNIX control stream for Linux and Darwin. Include after the platform
// socket, endpoint, credential and backing-file operations. The stream carries
// a 24-byte little-endian v1 offer and at most one right; payloads never pass
// through this layer. All supported hosts are little-endian.
#include "channel.h"
#include <errno.h>
#include <poll.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

typedef struct {
    uint32_t magic, version, busy, reserved;
    int64_t extent;
} ChannelOffer;
_Static_assert(sizeof(ChannelOffer) == 24, "unexpected channel offer layout");
static const ChannelOffer busy_offer = {0x434d534a, 1, 1, 0, 0};

struct Channel {
    ChannelEndpoint endpoint;
    int listener, bound;
    int peer, connected, backing;
    int contender;
    size_t cursor, busy_cursor;
    ChannelOffer offer;
    uint8_t *view;
};

static int pending(void) {
    return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
}

void jai_channel_reset(Channel *c) {
    int error = errno;
    if (c->view) munmap(c->view, (size_t)c->offer.extent);
    if (c->backing >= 0) close(c->backing);
    if (c->peer >= 0) close(c->peer);
    c->view = NULL;
    c->backing = c->peer = -1;
    c->cursor = 0;
    errno = error;
}

void jai_channel_close(Channel *c) {
    if (!c) return;
    int error = errno;
    jai_channel_reset(c);
    if (c->contender >= 0) close(c->contender);
    if (c->listener >= 0) close(c->listener);
    channel_endpoint_close(&c->endpoint, c->bound);
    free(c);
    errno = error;
}

static Channel *open_channel(const uint8_t *name, int64_t count, int64_t extent) {
    if (!name || count <= 0 || count > 80 || extent < 0) {
        errno = EINVAL;
        return NULL;
    }
    Channel *c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->listener = c->peer = c->contender = c->backing = -1;
    struct sockaddr_un addr = {0};
    socklen_t length;
    if (channel_endpoint(&c->endpoint, name, count, extent != 0, &addr, &length) < 0) goto fail;
    if (extent) {
        c->listener = channel_socket();
        if (c->listener < 0 || bind(c->listener, (struct sockaddr *)&addr, length) < 0) goto fail;
        c->bound = 1;
#ifdef CHANNEL_DID_BIND
        if (CHANNEL_DID_BIND(&c->endpoint) < 0) goto fail;
#endif
        if (listen(c->listener, 8) < 0) goto fail;
        c->offer = (ChannelOffer){busy_offer.magic, busy_offer.version, 0, 0, extent};
    } else {
        c->peer = channel_socket();
        if (c->peer < 0) goto fail;
        if (connect(c->peer, (struct sockaddr *)&addr, length) < 0 && errno != EINPROGRESS) goto fail;
    }
    return c;
fail:
    jai_channel_close(c);
    return NULL;
}

Channel *jai_channel_connect(const uint8_t *name, int64_t count) {
    return open_channel(name, count, 0);
}

Channel *jai_channel_listen(const uint8_t *name, int64_t count, int64_t extent) {
    if (extent <= 0) {
        errno = EINVAL;
        return NULL;
    }
    return open_channel(name, count, extent);
}

static int map_channel(Channel *c) {
    size_t size = (size_t)c->offer.extent;
    void *view = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, c->backing, 0);
    if (view == MAP_FAILED) return -1;
    if (!view) {
        munmap(view, size);
        errno = EFAULT;
        return -1;
    }
    c->view = view;
    return 0;
}

// The kernel copies the right with the first successful byte, not the last.
// A short write resumes without sending another descriptor.
typedef union {
    struct cmsghdr align;
    unsigned char bytes[CMSG_SPACE(sizeof(int))];
} ChannelControl;

static int send_channel_offer(int fd, const ChannelOffer *offer, int backing, size_t *cursor) {
    struct iovec iov = {(uint8_t *)offer + *cursor, sizeof(*offer) - *cursor};
    struct msghdr msg = {0};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    ChannelControl control = {0};
    if (*cursor == 0 && backing >= 0) {
        msg.msg_control = control.bytes;
        msg.msg_controllen = sizeof(control.bytes);
        struct cmsghdr *header = CMSG_FIRSTHDR(&msg);
        header->cmsg_level = SOL_SOCKET;
        header->cmsg_type = SCM_RIGHTS;
        header->cmsg_len = CMSG_LEN(sizeof(int));
        memcpy(CMSG_DATA(header), &backing, sizeof(int));
    }
    ssize_t sent = sendmsg(fd, &msg, CHANNEL_SEND_FLAGS);
    if (sent < 0) return pending() ? CHANNEL_WAIT : CHANNEL_ERROR;
    if (!sent) { errno = EPIPE; return CHANNEL_ERROR; }
    *cursor += (size_t)sent;
    return *cursor == sizeof(*offer) ? CHANNEL_READY : CHANNEL_WAIT;
}

static int listener_step(Channel *c) {
    // Bound admission work even when attached. A partial BUSY offer never
    // displaces or delays the current peer or invalidates its mapped view.
    if (c->contender < 0) {
        int fd = channel_accept(c->listener);
        if (fd >= 0) {
            if (!channel_same_user(fd)) close(fd);
            else if (c->peer >= 0) c->contender = fd;
            else {
                c->peer = fd;
                c->backing = channel_backing(c->offer.extent);
                if (c->backing < 0 || map_channel(c) < 0) return CHANNEL_ERROR;
                return CHANNEL_INIT;
            }
        } else if (c->peer < 0 && !pending()) return CHANNEL_ERROR;
    }
    if (c->contender >= 0 &&
        send_channel_offer(c->contender, &busy_offer, -1, &c->busy_cursor) != CHANNEL_WAIT) {
        close(c->contender);
        c->contender = -1;
        c->busy_cursor = 0;
    }
    if (c->peer < 0) return CHANNEL_WAIT;
    if (c->cursor == sizeof(c->offer)) return CHANNEL_READY;
    return send_channel_offer(c->peer, &c->offer, c->backing, &c->cursor);
}

static int bad_offer(void) {
    errno = EPROTO;
    return CHANNEL_ERROR;
}

static int receive_channel_offer(Channel *c) {
    struct iovec iov = {(uint8_t *)&c->offer + c->cursor, sizeof(c->offer) - c->cursor};
    struct msghdr msg = {0};
    ChannelControl control;
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.bytes;
    msg.msg_controllen = sizeof(control.bytes);
    ssize_t n = recvmsg(c->peer, &msg, CHANNEL_RECV_FLAGS);
    if (n < 0) return pending() ? CHANNEL_WAIT : CHANNEL_ERROR;
    // Even truncated control can install multiple descriptors (including in
    // CMSG_SPACE alignment padding). Account for all before rejecting it.
    int invalid = msg.msg_flags & (MSG_CTRUNC | MSG_TRUNC);
    int fd_error = 0;
    for (struct cmsghdr *h = CMSG_FIRSTHDR(&msg); h; h = CMSG_NXTHDR(&msg, h)) {
        if (h->cmsg_level != SOL_SOCKET || h->cmsg_type != SCM_RIGHTS) {
            invalid = 1;
            continue;
        }
        if (h->cmsg_len != CMSG_LEN(sizeof(int))) invalid = 1;
        for (size_t i = 0; CMSG_LEN(i + sizeof(int)) <= h->cmsg_len; i += sizeof(int)) {
            int fd;
            memcpy(&fd, (uint8_t *)CMSG_DATA(h) + i, sizeof(fd));
            if (invalid || c->backing >= 0) {
                close(fd);
                invalid = 1;
            } else {
                c->backing = fd;
                if (channel_received_fd(fd) < 0) fd_error = errno;
            }
        }
    }
    if (fd_error) { errno = fd_error; return CHANNEL_ERROR; }
    if (invalid || n == 0) return bad_offer();
    c->cursor += (size_t)n;
    if (c->cursor != sizeof(c->offer)) return CHANNEL_WAIT;
    if (c->offer.magic != busy_offer.magic || c->offer.version != busy_offer.version ||
        c->offer.reserved) return bad_offer();
    if (c->offer.busy == 1 && !c->offer.extent && c->backing < 0) return CHANNEL_BUSY;
    if (c->offer.busy || c->offer.extent <= 0 || c->backing < 0) return bad_offer();
    struct stat st;
    if (fstat(c->backing, &st) < 0) return CHANNEL_ERROR;
    if (!S_ISREG(st.st_mode) || st.st_size != c->offer.extent) return bad_offer();
    return map_channel(c) < 0 ? CHANNEL_ERROR : CHANNEL_READY;
}

static int writer_step(Channel *c) {
    if (c->view) return CHANNEL_READY;
    if (!c->connected) {
        struct pollfd p = {c->peer, POLLOUT, 0};
        int ready = poll(&p, 1, 0);
        if (ready < 0) return pending() ? CHANNEL_WAIT : CHANNEL_ERROR;
        if (!ready) return CHANNEL_WAIT;
        int error = 0;
        socklen_t length = sizeof(error);
        if (getsockopt(c->peer, SOL_SOCKET, SO_ERROR, &error, &length) < 0) return CHANNEL_ERROR;
        if (error) { errno = error; return CHANNEL_ERROR; }
        if (!channel_same_user(c->peer)) return CHANNEL_ERROR;
        c->connected = 1;
    }
    return receive_channel_offer(c);
}

int32_t jai_channel_step(Channel *c, uint8_t **address, int64_t *extent) {
    int status = c->listener >= 0 ? listener_step(c) : writer_step(c);
    if (status == CHANNEL_READY || status == CHANNEL_INIT) {
        *address = c->view;
        *extent = c->offer.extent;
    }
    return status;
}

int32_t jai_channel_alive(Channel *c) {
    uint8_t byte;
    ssize_t n = recv(c->peer, &byte, 1, MSG_PEEK);
    // No application bytes are legal on the control connection after READY.
    if (n > 0) return bad_offer();
    return n < 0 && pending();
}
