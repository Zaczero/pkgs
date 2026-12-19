// Darwin socket ABI on x86-64 and arm64. Length precedes the one-byte family.
sa_family_t :: u8;
AF_INET6 :: 30;
SOMAXCONN :: 128;
SO_REUSEPORT :: 0x0200;
using,only(SO_NOSIGPIPE) P;
TCP_KEEPALIVE :: 0x10;
TCP_KEEPIDLE :: TCP_KEEPALIVE;
TCP_KEEPINTVL :: 0x101;
TCP_KEEPCNT :: 0x102;

sockaddr :: struct {
    sa_len: u8 = 16;
    sa_family: sa_family_t;
    sa_data: [14] u8;
}

sockaddr_in :: struct {
    sin_len: u8 = SOCKADDR_IN_SIZE;
    sin_family: sa_family_t;
    sin_port: u16;
    sin_addr: in_addr;
    sin_zero: [8] u8;
}

sockaddr_in6 :: struct {
    sin6_len: u8 = SOCKADDR_IN6_SIZE;
    sin6_family: sa_family_t;
    sin6_port: u16;
    sin6_flowinfo: u32;
    sin6_addr: in6_addr;
    sin6_scope_id: u32;
}

sockaddr_storage :: struct {
    ss_len: u8;
    ss_family: sa_family_t;
    __ss_pad1: [6] u8;
    __ss_align: s64;
    __ss_pad2: [112] u8;
}

addrinfo :: struct {
    ai_flags: AI;
    ai_family: s32;
    ai_socktype: SOCK;
    ai_protocol: IPPROTO;
    ai_addrlen: socklen_t;
    ai_canonname: *u8;
    ai_addr: *sockaddr;
    ai_next: *addrinfo;
}

AI :: enum_flags s32 {
    PASSIVE :: 1;
    CANONNAME :: 2;
    NUMERICHOST :: 4;
    ALL :: 0x100;
    ADDRCONFIG :: 0x400;
    V4MAPPED :: 0x800;
    NUMERICSERV :: 0x1000;
}

EAI_ADDRFAMILY :: 1;
EAI_AGAIN :: 2;
EAI_BADFLAGS :: 3;
EAI_FAIL :: 4;
EAI_FAMILY :: 5;
EAI_MEMORY :: 6;
EAI_NODATA :: 7;
EAI_NONAME :: 8;
EAI_SERVICE :: 9;
EAI_SOCKTYPE :: 10;
EAI_SYSTEM :: 11;
EAI_OVERFLOW :: 14;

MSG :: enum_flags s32 {
    NONE :: 0;
    OOB :: 1;
    PEEK :: 2;
    DONTROUTE :: 4;
    EOR :: 8;
    TRUNC :: 0x10;
    CTRUNC :: 0x20;
    WAITALL :: 0x40;
    DONTWAIT :: 0x80;
    NOSIGNAL :: 0x80000;
}

SCM :: enum s32 {
    RIGHTS :: 1;
    TIMESTAMP :: 2;
    CREDS :: 3;
}

#assert size_of(msghdr) == 48;
#assert size_of(cmsghdr) == 12;

// The SDK implements these as byte-swap macros on both supported CPUs.
htons :: (value: u16) -> u16 #no_context {
    return ((value & 0xff) << 8) | (value >> 8);
}
ntohs :: (value: u16) -> u16 #no_context { return htons(value); }
htonl :: (value: u32) -> u32 #no_context {
    return ((value & 0xff) << 24) | ((value & 0xff00) << 8) | ((value >> 8) & 0xff00) | (value >> 24);
}
ntohl :: (value: u32) -> u32 #no_context { return htonl(value); }

#scope_module
CMSG_ALIGNMENT :: 4;
set_socket_error :: (code: s32) { darwin_error().* = code; }

#scope_file
P :: #import "POSIX";
using,only(libc) P;
darwin_error :: () -> *s32 #foreign libc "__error";
darwin_accept :: (fd: s32, address: *sockaddr, length: *socklen_t) -> s32 #foreign libc "accept";

// Darwin has neither SOCK_CLOEXEC nor accept4. Set the descriptor flag before
// publishing the handle; this cannot be atomic with a concurrent fork/exec.
configure :: (fd: Socket) -> bool {
    if P.fcntl(fd, P.F_SETFD, cast(s32) P.FD_CLOEXEC) != 0 return false;
    enabled: s32 = 1;
    return setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, *enabled, SOCKET_OPTION_VALUE_SIZE) == 0;
}

adopt :: (fd: Socket) -> Socket {
    if fd == INVALID_SOCKET || configure(fd) return fd;
    code := get_last_socket_error();
    P.close(fd);
    set_socket_error(code);
    return INVALID_SOCKET;
}

#scope_export
socket :: (domain: s32, type: SOCK, protocol: IPPROTO) -> Socket {
    return adopt(P.socket(domain, xx type, xx protocol));
}

accept :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> Socket {
    return adopt(darwin_accept(socket, address, address_length));
}

socket_pair :: () -> success: bool, first: Socket, second: Socket {
    sockets: [2] s32;
    if socketpair(AF_UNIX, .STREAM, .IP, *sockets) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    if configure(sockets[0]) && configure(sockets[1]) return true, sockets[0], sockets[1];
    code := get_last_socket_error();
    P.close(sockets[0]);
    P.close(sockets[1]);
    set_socket_error(code);
    return false, INVALID_SOCKET, INVALID_SOCKET;
}
