// Linux socket types, resolver flags, options and descriptor creation.
#scope_file
P :: #import "POSIX";
using,only(libc) P;

#scope_export
AF_INET6  :: 10;

SOCK :: enum s32 {
    STREAM    :: 1;
    DGRAM     :: 2;
    RAW       :: 3;
    RDM       :: 4;
    SEQPACKET :: 5;
    DCCP      :: 6;
    PACKET    :: 10;
    NONBLOCK  :: 0x800;
    CLOEXEC   :: 0x80000;

    SOCK_STREAM :: STREAM;
}

MSG :: enum_flags s32 {
    NONE          :: 0;
    OOB           :: 0x1;
    PEEK          :: 0x2;
    DONTROUTE     :: 0x4;
    CTRUNC        :: 0x8;
    TRUNC         :: 0x20;
    DONTWAIT      :: 0x40;
    EOR           :: 0x80;
    WAITALL       :: 0x100;
    NOSIGNAL      :: 0x4000;
    MORE          :: 0x8000;
    WAITFORONE    :: 0x10000;
    CMSG_CLOEXEC  :: 0x40000000;
}

// getaddrinfo(3) request flags.
AI :: enum_flags s32 {
    PASSIVE     :: 0x1;
    CANONNAME   :: 0x2;
    NUMERICHOST :: 0x4;
    V4MAPPED    :: 0x8;
    ALL         :: 0x10;
    ADDRCONFIG  :: 0x20;
    IDN         :: 0x40;
    CANONIDN    :: 0x80;
    NUMERICSERV :: 0x400;
}

EAI_BADFLAGS   :: -1;
EAI_NONAME     :: -2;
EAI_AGAIN      :: -3;
EAI_FAIL       :: -4;
EAI_NODATA     :: -5;
EAI_FAMILY     :: -6;
EAI_SOCKTYPE   :: -7;
EAI_SERVICE    :: -8;
EAI_ADDRFAMILY :: -9;
EAI_MEMORY     :: -10;
EAI_SYSTEM     :: -11;
EAI_OVERFLOW   :: -12;

SO_DEBUG       :: 1;
SO_REUSEADDR   :: 2;
SO_TYPE        :: 3;
SO_DONTROUTE   :: 5;
SO_BROADCAST   :: 6;
SO_SNDBUF      :: 7;
SO_RCVBUF      :: 8;
SO_KEEPALIVE   :: 9;
SO_OOBINLINE   :: 10;
SO_LINGER      :: 13;
SO_REUSEPORT   :: 15;
SO_RCVLOWAT    :: 18;
SO_SNDLOWAT    :: 19;
SO_RCVTIMEO    :: 20;
SO_SNDTIMEO    :: 21;

IPV6_V6ONLY   :: 26;
TCP_KEEPIDLE  :: 4;
TCP_KEEPINTVL :: 5;
TCP_KEEPCNT   :: 6;

SOMAXCONN :: 4096;

// A list getaddrinfo allocates and only freeaddrinfo releases; ai_addr and
// ai_canonname belong to it, so copy what outlives the free.
addrinfo :: struct {
    ai_flags: AI;
    ai_family: s32;
    ai_socktype: SOCK;
    ai_protocol: IPPROTO;
    ai_addrlen: socklen_t;
    ai_addr: *sockaddr;
    ai_canonname: *u8;
    ai_next: *addrinfo;
}

SCM :: enum s32 {
    RIGHTS      :: 1;
    CREDENTIALS :: 2;
    SECURITY    :: 3;
    PIDFD       :: 4;
}

#scope_module
CMSG_ALIGNMENT :: 8;
set_socket_error :: (code: s32) { P.__errno_location().* = code; }

#scope_export
// These records must keep the 64-bit glibc socket-message ABI.
#assert size_of(msghdr) == 56;
#assert size_of(cmsghdr) == 16;

socket :: (domain: s32, type: SOCK, protocol: IPPROTO) -> Socket {
    return P.socket(domain, cast(s32) type | P.SOCK_CLOEXEC, xx protocol);
}
accept :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> Socket {
    return P.accept4(socket, address, address_length, P.SOCK_CLOEXEC);
}

htons :: (value: u16) -> u16 #foreign libc;
ntohs :: (value: u16) -> u16 #foreign libc;
htonl :: (value: u32) -> u32 #foreign libc;
ntohl :: (value: u32) -> u32 #foreign libc;

socket_pair :: () -> success: bool, first: Socket, second: Socket {
    sockets: [2] s32;
    if socketpair(AF_UNIX, cast(SOCK) (cast(s32) SOCK.STREAM | P.SOCK_CLOEXEC), .IP, *sockets) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    return true, sockets[0], sockets[1];
}
