// WinSock 2 on Win64. A SOCKET is UINT_PTR, not an int file descriptor.
Socket :: u64;
INVALID_SOCKET :: cast(u64) 0xffffffffffffffff;
socklen_t :: s32;
AF_INET6 :: 23;
AF_UNIX :: 1;
SOL_SOCKET :: 0xffff;
SO_ERROR :: 0x1007;
SO_EXCLUSIVEADDRUSE :: -5;
SOMAXCONN :: 0x7fffffff;
TCP_KEEPIDLE :: 3;
TCP_KEEPCNT :: 16;
TCP_KEEPINTVL :: 17;
WSAEINVAL :: 10022;
WSAEWOULDBLOCK :: 10035;
WSAEMSGSIZE :: 10040;
WSAECONNABORTED :: 10053;

// IN6_ADDR is aligned to a WORD, not a DWORD.
in6_addr :: struct {
    __in6_u: union {
        __u6_addr8: [16] u8;
        __u6_addr16: [8] u16;
    };
}

addrinfo :: struct {
    ai_flags: AI;
    ai_family: s32;
    ai_socktype: SOCK;
    ai_protocol: IPPROTO;
    ai_addrlen: u64;
    ai_canonname: *u8;
    ai_addr: *sockaddr;
    ai_next: *addrinfo;
}

AI :: enum_flags s32 {
    PASSIVE :: 1;
    CANONNAME :: 2;
    NUMERICHOST :: 4;
    NUMERICSERV :: 8;
    ALL :: 0x100;
    ADDRCONFIG :: 0x400;
    V4MAPPED :: 0x800;
}

EAI_AGAIN :: 11002;
EAI_BADFLAGS :: WSAEINVAL;
EAI_FAIL :: 11003;
EAI_FAMILY :: 10047;
EAI_MEMORY :: 8;
EAI_NONAME :: 11001;
EAI_SERVICE :: 10109;
EAI_SOCKTYPE :: 10044;

MSG :: enum_flags s32 {
    NONE :: 0;
    OOB :: 1;
    PEEK :: 2;
    DONTROUTE :: 4;
    WAITALL :: 8;
    TRUNC :: 0x100;
    CTRUNC :: 0x200;
}

#scope_module
invalid_address :: () { WSASetLastError(WSAEINVAL); }

#scope_file
ws2 :: #system_library "ws2_32";
kernel :: #system_library "kernel32";
WSA_FLAG_NO_HANDLE_INHERIT :: 0x80;
WSA_FLAG_OVERLAPPED :: 1;
HANDLE_FLAG_INHERIT :: 1;
FIONBIO :: -2147195266;

WSADATA :: struct {
    wVersion: u16;
    wHighVersion: u16;
    iMaxSockets: u16;
    iMaxUdpDg: u16;
    lpVendorInfo: *u8;
    szDescription: [257] u8;
    szSystemStatus: [129] u8;
}
#assert size_of(WSADATA) == 408;

WSAStartup :: (version: u16, data: *WSADATA) -> s32 #foreign ws2;
WSACleanup :: () -> s32 #foreign ws2;
WSASetLastError :: (code: s32) #foreign ws2;
WSASocketW :: (family: s32, type: s32, protocol: s32, info: *void, group: u32, flags: u32) -> Socket #foreign ws2;
closesocket :: (socket: Socket) -> s32 #foreign ws2;
ioctlsocket :: (socket: Socket, cmd: s32, arg: *u32) -> s32 #foreign ws2;
SetHandleInformation :: (handle: *void, mask: u32, flags: u32) -> s32 #foreign kernel;
GetLastError :: () -> u32 #foreign kernel;
win_accept :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> Socket #foreign ws2 "accept";
win_send :: (socket: Socket, buffer: *void, count: s32, flags: MSG) -> s32 #foreign ws2 "send";
win_recv :: (socket: Socket, buffer: *void, count: s32, flags: MSG) -> s32 #foreign ws2 "recv";
win_sendto :: (socket: Socket, buffer: *void, count: s32, flags: MSG, address: *sockaddr, length: socklen_t) -> s32 #foreign ws2 "sendto";
win_recvfrom :: (socket: Socket, buffer: *void, count: s32, flags: MSG, address: *sockaddr, length: *socklen_t) -> s32 #foreign ws2 "recvfrom";

// Do not truncate a datagram or turn a large size into a negative int.
valid_count :: (count: u64) -> bool {
    if count <= 0x7fffffff return true;
    WSASetLastError(WSAEMSGSIZE);
    return false;
}

#scope_export
get_last_socket_error :: () -> s32 #foreign ws2 "WSAGetLastError";

// Each successful startup owns one reference. Balance it after all socket
// operations have finished; the last cleanup shuts down WinSock process-wide.
socket_init :: () -> bool {
    data: WSADATA;
    code := WSAStartup(0x0202, *data);
    if code != 0 {
        WSASetLastError(code);
        return false;
    }
    if data.wVersion != 0x0202 {
        WSACleanup();
        WSASetLastError(10092); // WSAVERNOTSUPPORTED
        return false;
    }
    return true;
}

socket_cleanup :: () -> bool { return WSACleanup() == 0; }

socket :: (domain: s32, type: SOCK, protocol: IPPROTO) -> Socket {
    return WSASocketW(domain, xx type, xx protocol, null, 0, WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
}

accept :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> Socket {
    peer := win_accept(socket, address, address_length);
    if peer == INVALID_SOCKET return peer;
    if SetHandleInformation(cast(*void) peer, HANDLE_FLAG_INHERIT, 0) != 0 return peer;
    code := GetLastError();
    closesocket(peer);
    WSASetLastError(cast,no_check(s32) code);
    return INVALID_SOCKET;
}

// In particular, WSAEWOULDBLOCK with nonblocking linger leaves a live
// socket. The caller retains ownership on failure and can change the mode.
close_and_reset :: (socket: *Socket) -> bool {
    if socket.* == INVALID_SOCKET return true;
    if closesocket(socket.*) != 0 return false;
    socket.* = INVALID_SOCKET;
    return true;
}

set_blocking :: (socket: Socket, blocking: bool) -> bool {
    mode: u32 = ifx blocking then 0 else 1;
    return ioctlsocket(socket, FIONBIO, *mode) == 0;
}

bind :: (socket: Socket, address: *void, length: socklen_t) -> s32 #foreign ws2;
connect :: (socket: Socket, address: *void, length: socklen_t) -> s32 #foreign ws2;
listen :: (socket: Socket, backlog: s32) -> s32 #foreign ws2;
shutdown :: (socket: Socket, how: s32) -> s32 #foreign ws2;
getsockname :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> s32 #foreign ws2;
getpeername :: (socket: Socket, address: *sockaddr, address_length: *socklen_t) -> s32 #foreign ws2;
setsockopt :: (socket: Socket, level: s32, option: s32, value: *void, value_length: socklen_t) -> s32 #foreign ws2;
getsockopt :: (socket: Socket, level: s32, option: s32, value: *void, value_length: *socklen_t) -> s32 #foreign ws2;
getaddrinfo :: (node: *u8, service: *u8, hints: *addrinfo, result: **addrinfo) -> s32 #foreign ws2;
freeaddrinfo :: (result: *addrinfo) #foreign ws2;
inet_pton :: (family: s32, source: *u8, destination: *void) -> s32 #foreign ws2;
inet_ntop :: (family: s32, source: *void, destination: *u8, length: u64) -> *u8 #foreign ws2;
htons :: (value: u16) -> u16 #foreign ws2;
ntohs :: (value: u16) -> u16 #foreign ws2;
htonl :: (value: u32) -> u32 #foreign ws2;
ntohl :: (value: u32) -> u32 #foreign ws2;

send :: (socket: Socket, buffer: *void, count: u64, flags: MSG = .NONE) -> s64 {
    if !valid_count(count) return -1;
    return cast(s64) win_send(socket, buffer, xx count, flags);
}
recv :: (socket: Socket, buffer: *void, count: u64, flags: MSG = .NONE) -> s64 {
    if !valid_count(count) return -1;
    return cast(s64) win_recv(socket, buffer, xx count, flags);
}
sendto :: (socket: Socket, buffer: *void, count: u64, flags: MSG, address: *sockaddr, address_length: socklen_t) -> s64 {
    if !valid_count(count) return -1;
    return cast(s64) win_sendto(socket, buffer, xx count, flags, address, address_length);
}
recvfrom :: (socket: Socket, buffer: *void, count: u64, flags: MSG, address: *sockaddr, address_length: *socklen_t) -> s64 {
    if !valid_count(count) return -1;
    return cast(s64) win_recvfrom(socket, buffer, xx count, flags, address, address_length);
}

// WinSock has no socketpair. Use an exclusive loopback listener and verify
// the accepted peer against our client before publishing either endpoint.
// This is a connected byte stream, not a Unix ancillary-message channel.
socket_pair :: () -> success: bool, first: Socket, second: Socket {
    server := socket(AF_INET, .STREAM, .TCP);
    if server == INVALID_SOCKET return false, INVALID_SOCKET, INVALID_SOCKET;
    client := INVALID_SOCKET;
    peer := INVALID_SOCKET;
    connected := false;
    defer {
        code := get_last_socket_error();
        closesocket(server);
        if !connected {
            close_and_reset(*client);
            close_and_reset(*peer);
            WSASetLastError(code);
        }
    }

    exclusive: s32 = 1;
    if setsockopt(server, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, *exclusive, size_of(s32)) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    if bind(server, cast(u32) 0x7f000001, 0) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    if listen(server, 1) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    address: sockaddr_in;
    length: socklen_t = SOCKADDR_IN_SIZE;
    if getsockname(server, xx *address, *length) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    client = socket(AF_INET, .STREAM, .TCP);
    if client == INVALID_SOCKET return false, INVALID_SOCKET, INVALID_SOCKET;
    if connect(client, *address, length) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    local: sockaddr_in;
    if getsockname(client, xx *local, *length) != 0 return false, INVALID_SOCKET, INVALID_SOCKET;
    remote: sockaddr_in;
    peer = accept(server, xx *remote, *length);
    if peer == INVALID_SOCKET return false, INVALID_SOCKET, INVALID_SOCKET;
    if remote.sin_addr.s_addr != local.sin_addr.s_addr || remote.sin_port != local.sin_port {
        WSASetLastError(WSAECONNABORTED);
        return false, INVALID_SOCKET, INVALID_SOCKET;
    }
    connected = true;
    return true, client, peer;
}
