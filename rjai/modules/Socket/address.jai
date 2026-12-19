// Address types, protocol numbers and helpers shared by all native backends.
SOCKADDR_IN_SIZE :: 16;
SOCKADDR_IN6_SIZE :: 28;
SOCKET_OPTION_VALUE_SIZE :: 4;

AF_UNSPEC :: 0;
AF_INET   :: 2;

#if OS != .LINUX {
    SOCK :: enum s32 {
        STREAM :: 1;
        DGRAM :: 2;
        RAW :: 3;
        RDM :: 4;
        SEQPACKET :: 5;
        SOCK_STREAM :: STREAM;
    }

    SO_DEBUG     :: 0x0001;
    SO_REUSEADDR :: 0x0004;
    SO_KEEPALIVE :: 0x0008;
    SO_DONTROUTE :: 0x0010;
    SO_BROADCAST :: 0x0020;
    SO_LINGER    :: 0x0080;
    SO_OOBINLINE :: 0x0100;
    SO_SNDBUF    :: 0x1001;
    SO_RCVBUF    :: 0x1002;
    SO_SNDLOWAT  :: 0x1003;
    SO_RCVLOWAT  :: 0x1004;
    SO_SNDTIMEO  :: 0x1005;
    SO_RCVTIMEO  :: 0x1006;
    SO_TYPE      :: 0x1008;
    IPV6_V6ONLY  :: 27;
}

// Protocol numbers are not a promise of native transport support.
IPPROTO :: enum s32 {
    IP       :: 0;
    ICMP     :: 1;
    IGMP     :: 2;
    IPIP     :: 4;
    TCP      :: 6;
    EGP      :: 8;
    PUP      :: 12;
    UDP      :: 17;
    IDP      :: 22;
    TP       :: 29;
    DCCP     :: 33;
    IPV6     :: 41;
    RSVP     :: 46;
    GRE      :: 47;
    ESP      :: 50;
    AH       :: 51;
    ICMPV6   :: 58;
    MTP      :: 92;
    BEETPH   :: 94;
    ENCAP    :: 98;
    PIM      :: 103;
    COMP     :: 108;
    L2TP     :: 115;
    SCTP     :: 132;
    UDPLITE  :: 136;
    MPLS     :: 137;
    ETHERNET :: 143;
    RAW      :: 255;
    MPTCP    :: 262;

    // The Windows spelling, which portable callers use on every platform.
    IPPROTO_IPV6 :: 41;
}

SOL_IP     :: 0;
SOL_TCP    :: 6;
SOL_IPV6   :: 41;

TCP_NODELAY :: 1;
SHUT_RD   :: 0;
SHUT_WR   :: 1;
SHUT_RDWR :: 2;

in_addr :: struct {
    s_addr: u32;
}

#if OS != .MACOS {
    sa_family_t :: u16;

    sockaddr :: struct {
        sa_family: sa_family_t;
        sa_data: [14] u8;
    }

    sockaddr_in :: struct {
        sin_family: sa_family_t;
        sin_port: u16;
        sin_addr: in_addr;
        sin_zero: [8] u8;
    }

    sockaddr_in6 :: struct {
        sin6_family: sa_family_t;
        sin6_port: u16;
        sin6_flowinfo: u32;
        sin6_addr: in6_addr;
        sin6_scope_id: u32;
    }

    sockaddr_storage :: struct {
        ss_family: sa_family_t;
        __ss_padding: [118] u8;
        __ss_align: u64;
    }
}

in6addr_any :: [16] u8.[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

#assert size_of(sockaddr) == 16;
#assert size_of(sockaddr_in) == SOCKADDR_IN_SIZE;
#assert size_of(sockaddr_storage) == 128;
#assert size_of(sockaddr_in6) == SOCKADDR_IN6_SIZE;
#assert size_of(addrinfo) == 48;

bind :: (socket: Socket, address: [16] u8, port: u16) -> s32 {
    value: sockaddr_in6;
    value.sin6_family = AF_INET6;
    value.sin6_port = htons(port);
    value.sin6_addr.__in6_u.__u6_addr8 = address;
    return bind(socket, cast(*void) *value, SOCKADDR_IN6_SIZE);
}

bind :: (socket: Socket, address: u32, port: u16, family: s32 = AF_INET) -> s32 {
    return bind_ipv4(socket, .{htonl(address)}, port, family);
}

// Numeric IPv4 or IPv6 text only. Invalid addresses fail with
// EINVAL (WSAEINVAL on Windows), never a name lookup or wildcard fallback.
bind :: (socket: Socket, address: string, port: u16, family: s32) -> s32 {
    // INET6_ADDRSTRLEN includes the NUL. Never pass a truncated prefix.
    text: [46] u8;
    if address.count >= text.count {
        invalid_address();
        return -1;
    }
    for address {
        if it == 0 {
            invalid_address();
            return -1;
        }
        text[it_index] = it;
    }
    parsed: union {
        ipv4: in_addr;
        ipv6: [16] u8;
    };
    result := inet_pton(family, text.data, *parsed);
    if result != 1 {
        if result == 0 invalid_address();
        return -1;
    }
    if family == AF_INET6 return bind(socket, parsed.ipv6, port);
    return bind_ipv4(socket, parsed.ipv4, port, family);
}

#scope_file
bind_ipv4 :: (socket: Socket, address: in_addr, port: u16, family: s32) -> s32 {
    value: sockaddr_in;
    #if OS == .MACOS {
        if family < 0 || family > 255 {
            invalid_address();
            return -1;
        }
    }
    value.sin_family = xx family;
    value.sin_port = htons(port);
    value.sin_addr = address;
    return bind(socket, cast(*void) *value, SOCKADDR_IN_SIZE);
}

#scope_export

accept_v6 :: (socket: Socket) -> client: Socket, address: sockaddr_in6 {
    peer: sockaddr_in6;
    peer_length: socklen_t = SOCKADDR_IN6_SIZE;
    return accept(socket, cast(*sockaddr) *peer, *peer_length), peer;
}

// Optional TCP settings are in seconds and probes. A failed operation does
// not roll back earlier successful settings. Read get_last_socket_error().
set_keepalive :: (socket: Socket, enabled: bool, idle_seconds_before_keepalive: s32 = 0, keepalive_interval_seconds: s32 = 0, num_keepalive_attempts: s32 = 0) -> bool {
    value: s32 = ifx enabled then 1 else 0;
    if setsockopt(socket, SOL_SOCKET, SO_KEEPALIVE, *value, SOCKET_OPTION_VALUE_SIZE) != 0 return false;
    if !enabled return true;
    if idle_seconds_before_keepalive > 0 && setsockopt(socket, SOL_TCP, TCP_KEEPIDLE, *idle_seconds_before_keepalive, SOCKET_OPTION_VALUE_SIZE) != 0 return false;
    if keepalive_interval_seconds > 0 && setsockopt(socket, SOL_TCP, TCP_KEEPINTVL, *keepalive_interval_seconds, SOCKET_OPTION_VALUE_SIZE) != 0 return false;
    if num_keepalive_attempts > 0 && setsockopt(socket, SOL_TCP, TCP_KEEPCNT, *num_keepalive_attempts, SOCKET_OPTION_VALUE_SIZE) != 0 return false;
    return true;
}
