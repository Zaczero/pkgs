// Run natively with `jai run modules/Socket/tests/loopback.jai -q`.
// No DNS or external server: use numeric addresses and OS-selected ports.
#import "Basic";
S :: #import "Socket";

#if OS == .WINDOWS {
    kernel :: #system_library "kernel32";
    GetHandleInformation :: (handle: *void, flags: *u32) -> s32 #foreign kernel;
    check_private :: (fd: S.Socket) {
        flags: u32;
        require(GetHandleInformation(cast(*void) fd, *flags) != 0 && (flags & 1) == 0);
    }
    WOULD_BLOCK :: S.WSAEWOULDBLOCK;
    INVALID_ADDRESS :: S.WSAEINVAL;
    #assert size_of(S.Socket) == 8;
} else {
    P :: #import "POSIX";
    check_private :: (fd: S.Socket) {
        require(P.fcntl(fd, P.F_GETFD) == P.FD_CLOEXEC);
    }
    WOULD_BLOCK :: P.EAGAIN;
    INVALID_ADDRESS :: P.EINVAL;
    #assert size_of(S.Socket) == 4;
}

require :: (ok: bool, location := #caller_location) {
    if !ok {
        code := S.get_last_socket_error();
        print("Socket check failed at line % (error %)\n", location.line_number, code);
        exit(1);
    }
}

exchange :: (client: S.Socket, peer: S.Socket) {
    check_private(client);
    check_private(peer);
    require(S.set_blocking(peer, false));
    byte: u8;
    require(S.recv(peer, *byte, 1) == -1 && S.get_last_socket_error() == WOULD_BLOCK);
    require(S.set_blocking(peer, true));
    #if OS == .WINDOWS {
        require(S.send(client, *byte, 0x80000000) == -1 && S.get_last_socket_error() == S.WSAEMSGSIZE);
    }
    payload: u8 = 0xa5;
    require(S.send(client, *payload, 1) == 1);
    require(S.shutdown(client, S.SHUT_WR) == 0);
    require(S.recv(peer, *byte, 1) == 1 && byte == payload);
    require(S.recv(peer, *byte, 1) == 0);
    require(S.send(peer, *payload, 1) == 1 && S.recv(client, *byte, 1) == 1 && byte == payload);
}

loopback :: (family: s32, host: string, size: S.socklen_t) {
    server := S.socket(family, .STREAM, .TCP);
    require(server != S.INVALID_SOCKET);
    check_private(server);
    require(S.bind(server, "127.0.0.1\0!", 0, family) == -1 && S.get_last_socket_error() == INVALID_ADDRESS);
    require(S.bind(server, host, 0, family) == 0 && S.listen(server, 2) == 0);
    address: S.sockaddr_storage;
    length: S.socklen_t = size_of(S.sockaddr_storage);
    require(S.getsockname(server, xx *address, *length) == 0 && length == size);
    require(cast(s32) address.ss_family == family);
    #if OS == .MACOS { require(address.ss_len == length); }
    endpoint := S.to_string(*address);
    require(endpoint.count > host.count);
    free(endpoint);
    require(S.to_string(cast(*S.sockaddr) *address, length - 1).count == 0);
    client := S.socket(family, .STREAM, .TCP);
    require(client != S.INVALID_SOCKET && S.connect(client, *address, length) == 0);
    peer := S.accept(server, null, null);
    require(peer != S.INVALID_SOCKET);
    require(S.set_keepalive(client, true, 60, 10, 3));
    exchange(client, peer);
    require(S.close_and_reset(*client) && client == S.INVALID_SOCKET && S.close_and_reset(*client));
    require(S.close_and_reset(*peer) && S.close_and_reset(*server));
}

datagram :: () {
    a := S.socket(S.AF_INET, .DGRAM, .UDP);
    b := S.socket(S.AF_INET, .DGRAM, .UDP);
    require(a != S.INVALID_SOCKET && b != S.INVALID_SOCKET);
    require(S.bind(a, cast(u32) 0x7f000001, 0) == 0);
    destination: S.sockaddr_in;
    length: S.socklen_t = S.SOCKADDR_IN_SIZE;
    require(S.getsockname(a, xx *destination, *length) == 0);
    require(S.ntohl(destination.sin_addr.s_addr) == 0x7f000001 && destination.sin_port != 0);
    byte: u8 = 42;
    require(S.sendto(b, *byte, 1, .NONE, xx *destination, length) == 1);
    source: S.sockaddr_in;
    byte = 0;
    require(S.recvfrom(a, *byte, 1, .NONE, xx *source, *length) == 1 && byte == 42);
    require(source.sin_addr.s_addr == destination.sin_addr.s_addr && source.sin_port != 0);
    require(S.close_and_reset(*a) && S.close_and_reset(*b));
}

main :: () {
    require(S.socket_init());
    require(S.htons(0x1234) == 0x3412 && S.ntohs(0x3412) == 0x1234);
    require(S.htonl(0x7f000001) == 0x0100007f && S.ntohl(0x0100007f) == 0x7f000001);
    hints: S.addrinfo;
    hints.ai_family = S.AF_INET;
    hints.ai_socktype = .STREAM;
    hints.ai_flags = S.AI.NUMERICHOST | S.AI.NUMERICSERV;
    result: *S.addrinfo;
    require(S.getaddrinfo("127.0.0.1", "54321", *hints, *result) == 0 && result != null);
    require(result.ai_addrlen == S.SOCKADDR_IN_SIZE && result.ai_addr != null);
    text := S.to_string(result.ai_addr, S.SOCKADDR_IN_SIZE);
    S.freeaddrinfo(result);
    require(text == "127.0.0.1:54321");
    free(text);
    loopback(S.AF_INET, "127.0.0.1", S.SOCKADDR_IN_SIZE);
    loopback(S.AF_INET6, "::1", S.SOCKADDR_IN6_SIZE);
    datagram();
    #if OS == .MACOS {
        require(S.CMSG_SPACE(1) == 16 && S.CMSG_LEN(1) == 13);
    }
    ok, a, b := S.socket_pair();
    require(ok);
    exchange(a, b);
    require(S.close_and_reset(*a) && S.close_and_reset(*b));
    require(S.socket_cleanup());
    print("Socket loopback OK\n");
}
