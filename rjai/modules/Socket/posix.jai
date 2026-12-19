// POSIX descriptor operations and ancillary messages. Raw socketpair follows
// the OS; socket_pair returns two close-on-exec stream descriptors.
#scope_file

P :: #import "POSIX";
using,only(libc) P;

#scope_export

// Re-export the POSIX declarations themselves. A forwarding procedure would
// compete with the same libc call when a program imports both modules.
using,only(socklen_t, AF_UNIX, SOL_SOCKET, SO_ERROR, msghdr, cmsghdr) P;
using,only(connect, bind, listen, getsockopt) P;

// Descriptors are owned by the caller and invalid after close. The module
// never retries close: Linux may have released the descriptor after an EINTR
// result, so retrying could close a reused fd.
Socket :: s32;
INVALID_SOCKET :: -1;

in6_addr :: struct {
    // Keep the glibc spelling because Linux network
    // clients inspect __in6_u.__u6_addr8 directly. The union supplies the
    // same sixteen network-order bytes through aligned integer views.
    __in6_u: union {
        __u6_addr8: [16] u8;
        __u6_addr16: [8] u16;
        __u6_addr32: [4] u32;
    };
}

// --- Ancillary messages: sendmsg, recvmsg --------------------------------------

CMSG_ALIGN :: (len: $T) -> u64 #no_context {
    length := cast(u64) len;
    word_size := cast(u64) CMSG_ALIGNMENT;
    return (length + word_size - 1) & ~(word_size - 1);
}

CMSG_SPACE :: (len: $T) -> u64 #no_context {
    return CMSG_ALIGN(cast(u64) len) + CMSG_ALIGN(size_of(cmsghdr));
}

CMSG_LEN :: (len: $T) -> u64 #no_context {
    return CMSG_ALIGN(size_of(cmsghdr)) + cast(u64) len;
}

CMSG_DATA :: (cmsg: *cmsghdr) -> *u8 #no_context {
    return cast(*u8) cmsg + CMSG_ALIGN(size_of(cmsghdr));
}

CMSG_FIRSTHDR :: (mhdr: *msghdr) -> *cmsghdr #no_context {
    if mhdr.msg_controllen < size_of(cmsghdr) return null;
    return cast(*cmsghdr) mhdr.msg_control;
}

// glibc's inline __cmsg_nxthdr, used by the CMSG_NXTHDR macro.
__cmsg_nxthdr :: (__mhdr: *msghdr, __cmsg: *cmsghdr) -> *cmsghdr #no_context {
    length := cast(u64) __cmsg.cmsg_len;
    header_size := cast(u64) size_of(cmsghdr);
    word_size := cast(u64) CMSG_ALIGNMENT;
    padding := (word_size - (length & (word_size - 1))) & (word_size - 1);
    size_needed := header_size + padding;
    if length < header_size return null;

    control_start := cast(*u8) __mhdr.msg_control;
    current := cast(*u8) __cmsg;
    control_end := control_start + __mhdr.msg_controllen;
    remaining := cast(u64) (control_end - current);
    if remaining < size_needed return null;
    if remaining - size_needed < length return null;

    // Only now is cmsg_len safe for aligned pointer arithmetic.
    return cast(*cmsghdr) (current + CMSG_ALIGN(length));
}

CMSG_NXTHDR :: (mhdr: *msghdr, cmsg: *cmsghdr) -> *cmsghdr #no_context {
    #if OS == .MACOS { if !cmsg return CMSG_FIRSTHDR(mhdr); }
    return __cmsg_nxthdr(mhdr, cmsg);
}

socketpair  :: (domain: s32, type: SOCK, protocol: IPPROTO, sockets: *[2] s32) -> s32 #foreign libc;
getsockname :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> s32 #foreign libc;
getpeername :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> s32 #foreign libc;
send        :: (socket: Socket, buffer: *void, count: u64, flags: MSG = .NONE) -> s64 #foreign libc;
recv        :: (socket: Socket, buffer: *void, count: u64, flags: MSG = .NONE) -> s64 #foreign libc;
sendto      :: (socket: Socket, buffer: *void, count: u64, flags: MSG, address: *sockaddr, address_length: socklen_t) -> s64 #foreign libc;
recvfrom    :: (socket: Socket, buffer: *void, count: u64, flags: MSG, address: *sockaddr, address_length: *socklen_t) -> s64 #foreign libc;
sendmsg     :: (socket: Socket, message: *msghdr, flags: MSG = .NONE) -> s64 {
    return P.sendmsg(socket, message, xx flags);
}
recvmsg     :: (socket: Socket, message: *msghdr, flags: MSG = .NONE) -> s64 {
    return P.recvmsg(socket, message, xx flags);
}
shutdown    :: (socket: Socket, how: s32) -> s32 #foreign libc;
setsockopt  :: (socket: Socket, level: s32, option: s32, value: *void, value_length: socklen_t) -> s32 #foreign libc;

getaddrinfo  :: (node: *u8, service: *u8, hints: *addrinfo, result: **addrinfo) -> s32 #foreign libc;
freeaddrinfo :: (result: *addrinfo) #foreign libc;
gai_strerror :: (error: s32) -> *u8 #foreign libc;

inet_pton :: (family: s32, source: *u8, destination: *void) -> s32 #foreign libc;
inet_ntop :: (family: s32, source: *void, destination: *u8, length: socklen_t) -> *u8 #foreign libc;

// --- Helpers --------------------------------------------------------------------

// Sockets need no process-wide setup on POSIX.
socket_init :: () -> bool {
    return true;
}

socket_cleanup :: () -> bool { return true; }

get_last_socket_error :: () -> s32 {
    return P.errno();
}

#scope_module
invalid_address :: () { set_socket_error(P.EINVAL); }

#scope_export
// Invalidating before the call makes the handle single-owner even when close
// reports EINTR, whose descriptor lifetime is not safe to infer or retry.
close_and_reset :: (socket: *Socket) -> bool {
    value := socket.*;
    if value == INVALID_SOCKET return true;
    socket.* = INVALID_SOCKET;
    return P.close(value) == 0;
}

set_blocking :: (socket: Socket, blocking: bool) -> bool {
    flags := P.fcntl(socket, P.F_GETFL);
    if flags < 0 return false;
    if blocking {
        flags &= ~P.O_NONBLOCK;
    } else {
        flags |= P.O_NONBLOCK;
    }
    return P.fcntl(socket, P.F_SETFL, flags) == 0;
}
